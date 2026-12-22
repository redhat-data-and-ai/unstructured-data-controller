/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	operatorv1alpha1 "github.com/redhat-data-and-ai/unstructured-data-controller/api/v1alpha1"
	"github.com/redhat-data-and-ai/unstructured-data-controller/internal/controller/controllerutils"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/docling"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/filestore"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/unstructured"
)

const (
	requeueAfter                    = 15 * time.Second
	DocumentProcessorControllerName = "DocumentProcessor"
)

var (
	maxDoclingConversionAttempts = 3
)

// DocumentProcessorReconciler reconciles a DocumentProcessor object
type DocumentProcessorReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=operator.dataverse.redhat.com,namespace=unstructured-controller-namespace,resources=documentprocessors,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=operator.dataverse.redhat.com,namespace=unstructured-controller-namespace,resources=documentprocessors/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=operator.dataverse.redhat.com,namespace=unstructured-controller-namespace,resources=documentprocessors/finalizers,verbs=update

func (r *DocumentProcessorReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	logger.Info("reconciling", "controller", DocumentProcessorControllerName)

	isHealthy, err := IsConfigCRHealthy(ctx, r.Client, req.Namespace)
	if err != nil {
		logger.Error(err, "failed to check if Config CR is healthy")
		return ctrl.Result{}, err
	}
	if !isHealthy {
		logger.Info("Config CR is not ready yet, will try again in a bit ...")
		return ctrl.Result{
			RequeueAfter: 10 * time.Second,
		}, nil
	}

	documentProcessorCR := &operatorv1alpha1.DocumentProcessor{}
	if err := r.Get(ctx, req.NamespacedName, documentProcessorCR); err != nil {
		logger.Error(err, "failed to get DocumentProcessor CR")
		return ctrl.Result{}, err
	}

	documentProcessorCR = documentProcessorCR.DeepCopy()

	applyVLMDefaults(documentProcessorCR)
	documentProcessorCR.Spec.DocumentProcessorConfig.SetDefaults()

	if err := injectAndValidateVLMConfig(documentProcessorCR); err != nil {
		return r.handleError(ctx, documentProcessorCR, err)
	}

	// set status to waiting
	if err := controllerutils.StatusPatch(ctx, r.Client, documentProcessorCR, func() {
		documentProcessorCR.SetWaiting()
	}); err != nil {
		logger.Error(err, "failed to update DocumentProcessor CR status")
		return ctrl.Result{}, err
	}

	cfg := documentProcessorCR.Spec.DocumentProcessorConfig.DoclingConfig
	doclingCfg := &docling.DoclingConfig{
		FromFormats:                     cfg.FromFormats,
		ToFormats:                       cfg.ToFormats,
		ImageExportMode:                 cfg.ImageExportMode,
		DoOCR:                           cfg.DoOCR,
		ForceOCR:                        cfg.ForceOCR,
		OCREngine:                       cfg.OCREngine, //nolint:staticcheck // backwards compatibility
		OCRLang:                         cfg.OCRLang,
		OCRPreset:                       cfg.OCRPreset,
		PDFBackend:                      cfg.PDFBackend,
		Pipeline:                        cfg.Pipeline,
		TableMode:                       cfg.TableMode,
		TableCellMatching:               cfg.TableCellMatching,
		DoTableStructure:                cfg.DoTableStructure,
		IncludeImages:                   cfg.IncludeImages,
		IncludePageImages:               cfg.IncludePageImages,
		ImagesScale:                     parseFloat64Ptr(cfg.ImagesScale),
		DoCodeEnrichment:                cfg.DoCodeEnrichment,
		DoFormulaEnrichment:             cfg.DoFormulaEnrichment,
		DoPictureClassification:         *cfg.DoPictureClassification,
		DoPictureDescription:            *cfg.DoPictureDescription,
		DoChartExtraction:               cfg.DoChartExtraction,
		PictureDescriptionAPI:           convertPictureDescriptionAPI(cfg.PictureDescriptionAPI),
		PictureDescriptionAreaThreshold: parseFloat64Ptr(cfg.PictureDescriptionAreaThreshold),
		DocumentTimeout:                 parseFloat64Ptr(cfg.DocumentTimeout),
		PageRange:                       cfg.PageRange,
		MdPageBreakPlaceholder:          cfg.MdPageBreakPlaceholder,
	}

	// Inject auth header into wire config only (secret, not stored in metadata).
	if doclingCfg.PictureDescriptionAPI != nil && vlmAPIKey != "" {
		if doclingCfg.PictureDescriptionAPI.Headers == nil {
			doclingCfg.PictureDescriptionAPI.Headers = map[string]string{}
		}
		doclingCfg.PictureDescriptionAPI.Headers["Authorization"] = "Bearer " + vlmAPIKey
	}

	if err := injectVLMEngine(doclingCfg, cfg.VLMPipelineCustomConfig); err != nil {
		return r.handleError(ctx, documentProcessorCR, err)
	}

	fs, err := filestore.New(ctx, dataStorageDirectory, dataStorageBucket)
	if err != nil {
		if IsAWSClientNotInitializedError(err) {
			logger.Info("ControllerConfig has not initialized AWS clients yet, will try again in a bit ...")
			return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
		}
		logger.Error(err, "failed to create filestore")
		return r.handleError(ctx, documentProcessorCR, err)
	}
	// read from upstream stage directory, write to own stage directory
	pipelineName, err := controllerutils.ParentPipelineNameFromOwnerReference(documentProcessorCR)
	if err != nil {
		return r.handleError(ctx, documentProcessorCR, err)
	}
	inputPath := unstructured.StagePath(pipelineName, documentProcessorCR.Spec.DependsOn[0].Name)
	outputPath := unstructured.StagePath(pipelineName, documentProcessorCR.Spec.StageName)

	jobProcessingErrors, err := r.reconcileInFlightJobs(ctx, documentProcessorCR, inputPath, outputPath, fs)
	if err != nil {
		return r.handleError(ctx, documentProcessorCR, err)
	}

	start := time.Now()
	filePaths, err := fs.ListFilesInPath(ctx, inputPath)
	if err != nil {
		logger.Error(err, "failed to list files in path")
		return r.handleError(ctx, documentProcessorCR, err)
	}
	logger.Info("successfully listed files in s3 path", "filePath", inputPath, "filePathCount", len(filePaths), "timeTaken", time.Since(start))

	status := &statusGuard{client: r.Client, documentProcessorCR: documentProcessorCR}
	rawFilePaths := passThroughFirst(&documentProcessorCR.Spec.DocumentProcessorConfig, unstructured.FilterRawFilePaths(filePaths))
	documentProcessingErrors, doclingFull := processDocuments(ctx, rawFilePaths,
		func(rawFilePath string) error {
			return r.processDocument(ctx, rawFilePath, documentProcessorCR, doclingCfg, inputPath, outputPath, fs, status)
		})
	// Before the error return below, which would otherwise drop the count.
	if err := status.flushProcessed(ctx); err != nil {
		return r.handleError(ctx, documentProcessorCR, err)
	}

	if len(documentProcessingErrors) > 0 || len(jobProcessingErrors) > 0 {
		return r.handleError(ctx, documentProcessorCR, errors.New("failed to process jobs or documents"))
	}

	// The full slots may belong to another DocumentProcessor, leaving this one with no jobs.
	if len(documentProcessorCR.Status.Jobs) > 0 || doclingFull {
		logger.Info("some jobs are still pending or running, will requeue after a bit ...")
		return ctrl.Result{
			RequeueAfter: requeueAfter,
		}, nil
	}

	logger.Info("all jobs are completed, no need to requeue")

	successMessage := fmt.Sprintf("successfully reconciled document processor: %s", documentProcessorCR.Name)
	if err := controllerutils.StatusPatch(ctx, r.Client, documentProcessorCR, func() {
		documentProcessorCR.UpdateStatus(successMessage, nil)
	}); err != nil {
		logger.Error(err, "failed to update DocumentProcessor CR status", "namespace", documentProcessorCR.Namespace, "name", documentProcessorCR.Name)
		return r.handleError(ctx, documentProcessorCR, err)
	}
	logger.Info("successfully updated DocumentProcessor CR status", "status", documentProcessorCR.Status)

	return ctrl.Result{}, nil
}

// reconcileInFlightJobs polls docling for every job that has a task, all at
// once. Jobs that reconcileJob settles are removed by it; the ones docling has
// lost are handed to markLostJobs.
func (r *DocumentProcessorReconciler) reconcileInFlightJobs(ctx context.Context, documentProcessorCR *operatorv1alpha1.DocumentProcessor, inputPath, outputPath string, fs *filestore.FileStore) ([]error, error) {
	logger := log.FromContext(ctx)
	var jobProcessingErrors []error
	var lostJobs []operatorv1alpha1.Job
	// mu guards the slices above and serialises status patches: each merge-patches
	// the whole jobs list from the shared documentProcessorCR.
	var mu sync.Mutex
	patchStatus := func(mutate func()) error {
		mu.Lock()
		defer mu.Unlock()
		return controllerutils.StatusPatch(ctx, r.Client, documentProcessorCR, mutate)
	}
	var wg sync.WaitGroup
	// Cloned because the jobs' status patches rewrite Status.Jobs while this ranges over it.
	for _, job := range slices.Clone(documentProcessorCR.Status.Jobs) {
		// No task id means a lost task awaiting resubmission. Polling it would
		// release a semaphore slot a second time, taking one from a live task.
		if job.TaskID == "" {
			continue
		}
		wg.Go(func() {
			// controller-runtime recovers panics only on the reconcile goroutine.
			defer func() {
				if panicErr := recover(); panicErr != nil {
					mu.Lock()
					defer mu.Unlock()
					jobProcessingErrors = append(jobProcessingErrors,
						fmt.Errorf("reconciling job for %s panicked: %v", job.FilePath, panicErr))
				}
			}()
			logger.Info("reconciling job", "job", job)
			if err := r.reconcileJob(ctx, job, documentProcessorCR, inputPath, outputPath, fs, patchStatus); err != nil {
				mu.Lock()
				defer mu.Unlock()
				// Collected, not patched here: rebuilding Status.Jobs from this loop
				// would resurrect jobs reconcileJob already settled.
				if errors.Is(err, docling.ErrTaskNotFound) {
					lostJobs = append(lostJobs, job)
					return
				}
				jobProcessingErrors = append(jobProcessingErrors, err)
				logger.Error(err, "failed to process job", "job", job.FilePath)
			}
		})
	}
	wg.Wait()

	if len(lostJobs) == 0 {
		return jobProcessingErrors, nil
	}

	// Persisted now so the lost tasks do not look in-flight if this reconcile
	// later exits early.
	if err := controllerutils.StatusPatch(ctx, r.Client, documentProcessorCR, func() {
		markLostJobs(ctx, documentProcessorCR, lostJobs)
	}); err != nil {
		return nil, fmt.Errorf("recording docling tasks lost by the server: %w", err)
	}
	return jobProcessingErrors, nil
}

// markLostJobs records that docling no longer knows these jobs' tasks. Each
// keeps its Attempts and loses its task id, so it is resubmitted rather than
// polled. The attempt limit is applied at resubmission, after needsConversion
// has had the chance to count a conversion that was stored before the loss.
func markLostJobs(ctx context.Context, documentProcessorCR *operatorv1alpha1.DocumentProcessor, lostJobs []operatorv1alpha1.Job) {
	logger := log.FromContext(ctx)
	for _, job := range lostJobs {
		logger.Info("docling lost track of task, marking job for resubmission",
			"taskID", job.TaskID, "filePath", job.FilePath, "attempts", job.Attempts)
		job.TaskID = ""
		job.Status = string(docling.TaskStatusFailure)
		documentProcessorCR.AddOrUpdateJob(job)
	}
}

// storePageImages writes one file per rendered page beside the converted
// document, under the name PageImagePath gives it, and returns the pages it
// wrote. On failure that is the pages written before it, so a caller never
// records an image it does not have.
func storePageImages(ctx context.Context,
	pageImages []docling.PageImage, rawFilePath, inputPath, outputPath string, fs *filestore.FileStore) ([]int, error) {
	stored := make([]int, 0, len(pageImages))
	for _, pageImage := range pageImages {
		imagePath := unstructured.RemapToOutputDir(
			unstructured.PageImagePath(rawFilePath, pageImage.PageNo), inputPath, outputPath)
		if err := fs.Store(ctx, imagePath, pageImage.Data); err != nil {
			return stored, fmt.Errorf("storing page %d image for %s: %w", pageImage.PageNo, rawFilePath, err)
		}
		stored = append(stored, pageImage.PageNo)
	}

	if len(stored) > 0 {
		log.FromContext(ctx).Info("stored page images", "filePath", rawFilePath, "pages", len(stored))
	}
	return stored, nil
}

func (*DocumentProcessorReconciler) reconcileJob(ctx context.Context, job operatorv1alpha1.Job, documentProcessorCR *operatorv1alpha1.DocumentProcessor, inputPath, outputPath string, fs *filestore.FileStore, patchStatus func(mutate func()) error) (err error) {
	logger := log.FromContext(ctx)
	// recover from panic semaphore panic
	defer func() {
		if panicErr := recover(); panicErr != nil {
			logger.Info("recovered from panic in processJob, likely stale job from previous session", "panic", panicErr, "taskID", job.TaskID, "filePath", job.FilePath)
			if panicMessage, ok := panicErr.(string); ok && strings.Contains(panicMessage, docling.SemaphorePanicError) {
				logger.Info("semaphore panic detected, removing stale job", "taskID", job.TaskID)
				if updateErr := patchStatus(func() {
					documentProcessorCR.DeleteJobByFilePath(job.FilePath)
				}); updateErr != nil {
					logger.Error(updateErr, "failed to delete stale job after panic", "filePath", job.FilePath)
					err = updateErr
					return
				}

				logger.Info("successfully removed stale job after semaphore panic", "filePath", job.FilePath)
				err = fmt.Errorf("reconcileJob() function exited with panic: %v", panicErr)
				return
			}
			// we don't want to recover from other types of panic
			panic(panicErr)
		}
	}()

	doclingTaskStatus, doclingResponse, err := doclingClient.GetConvertedFile(ctx, job.TaskID)
	if err != nil {
		return err
	}

	switch doclingTaskStatus {
	case docling.TaskStatusSuccess, docling.TaskStatusPartialSuccess:
		partialErr := partialConversionError(doclingResponse)
		if partialErr != "" {
			logger.Info("docling converted only part of the file", "taskID", job.TaskID, "filePath", job.FilePath,
				"errors", doclingResponse.Errors, "attempts", job.Attempts)
			// Retried like a failure, since a page error such as a rate limit may pass;
			// kept as partial, with the error recorded, once the attempts run out.
			if job.Attempts < maxDoclingConversionAttempts {
				return patchStatus(func() {
					markForResubmission(documentProcessorCR, job)
				})
			}
		}
		logger.Info("docling task has been completed successfully, storing the converted file in the filestore", "taskID", job.TaskID, "filePath", job.FilePath)

		rawMeta, err := getRawFileMetadata(ctx, job.FilePath, fs)
		if err != nil {
			// The result is fetched and its slot freed, so store it rather than lose it.
			logger.Error(err, "failed to read raw file metadata, storing conversion without it", "filePath", job.FilePath)
			rawMeta = &unstructured.RawFileMetadata{UID: job.FileIdentifier}
		}

		convertedFileMetadata := unstructured.ConvertedFileMetadata{
			RawFilePath:       job.FilePath,
			FileIdentifier:    job.FileIdentifier,
			FilePath:          rawMeta.FilePath,
			FileName:          rawMeta.FileName,
			FileURL:           rawMeta.FileURL,
			SourceType:        rawMeta.SourceType,
			DocumentConverter: unstructured.DocumentConverterDocling,
			DoclingConfig:     documentProcessorCR.Spec.DocumentProcessorConfig.DoclingConfig,
			Error:             partialErr,
		}
		content := &unstructured.Content{
			Markdown: doclingResponse.Document.MDContent,
			// Stored as it arrived: the chunking stage posts it back to the
			// conversion service rather than parsing the file again.
			DoclingDocument: doclingResponse.Document.JSONDocument(),
		}
		if content.DoclingDocument == nil {
			// Expected whenever to_formats does not ask for "json", so not an
			// error. Logged because the alternative is a silently markdown
			// only artifact that looks the same as a correct one.
			logger.Info("conversion returned no structured document, storing markdown only",
				"taskID", job.TaskID, "filePath", job.FilePath)
		}

		// Never fatal: the conversion succeeded, and failing here would
		// discard it and leave a job that no attempt limit retires.
		pageImages, strippedDocument, imageErr := docling.TakePageImages(content.DoclingDocument)
		if imageErr != nil {
			logger.Error(imageErr, "could not take page images, storing the document with them",
				"taskID", job.TaskID, "filePath", job.FilePath)
		} else if stored, storeErr := storePageImages(
			ctx, pageImages, job.FilePath, inputPath, outputPath, fs); storeErr != nil {
			logger.Error(storeErr, "could not store page images, storing the document with them",
				"taskID", job.TaskID, "filePath", job.FilePath, "storedBeforeFailing", len(stored))
		} else {
			content.DoclingDocument = strippedDocument
			content.RenderedPages = stored
		}

		content.Markdown = docling.StripImageLinks(content.Markdown)

		convertedFile := unstructured.ConvertedFile{
			ConvertedDocument: &unstructured.ConvertedDocument{
				Metadata: &convertedFileMetadata,
				Content:  content,
			},
		}

		convertedFileBytes, err := json.Marshal(convertedFile)
		if err != nil {
			return err
		}
		convertedFilePath := unstructured.RemapToOutputDir(
			unstructured.ConvertedFilePath(job.FilePath), inputPath, outputPath)
		if err := fs.Store(ctx, convertedFilePath, convertedFileBytes); err != nil {
			return err
		}
		logger.Info("successfully stored the converted file in the filestore", "filePath", convertedFilePath)

		// remove the job from the status as nothing needs to be done for this job
		if updateErr := patchStatus(func() {
			documentProcessorCR.DeleteJobByFilePath(job.FilePath)
			documentProcessorCR.Status.FilesProcessed++
		}); updateErr != nil {
			logger.Error(updateErr, "failed to delete job from status as it has completed successfully", "filePath", job.FilePath)
			return updateErr
		}
		logger.Info("successfully removed job from status as it has completed successfully", "filePath", job.FilePath)

	case docling.TaskStatusFailure, docling.TaskStatusSkipped:
		logger.Info("docling task has failed or skipped, will be retried", "taskID", job.TaskID, "filePath", job.FilePath)
		// if the attempts > max attempts, remove the job from the status
		if job.Attempts >= maxDoclingConversionAttempts {
			logger.Error(fmt.Errorf("failed to convert file, max attempts reached for file: %s", job.FilePath), "failed to convert file, max attempts reached")
			rawMeta, metaErr := getRawFileMetadata(ctx, job.FilePath, fs)
			if metaErr != nil {
				logger.Error(metaErr, "failed to read raw file metadata for failed conversion", "filePath", job.FilePath)
				rawMeta = &unstructured.RawFileMetadata{UID: job.FileIdentifier}
			}
			written, err := writeFailedConversionResult(ctx, job.FilePath, rawMeta, maxConversionAttemptsReason,
				documentProcessorCR.Spec.DocumentProcessorConfig.DoclingConfig, inputPath, outputPath, fs)
			if err != nil {
				// The task has ended and released its slot, so it must not be polled again:
				// with no task id, jobGiveUp retries the record on the next pass.
				return errors.Join(err, patchStatus(func() {
					markForResubmission(documentProcessorCR, job)
				}))
			}
			if updateErr := patchStatus(func() {
				giveUpOnConversion(documentProcessorCR, job.FilePath, written)
			}); updateErr != nil {
				logger.Error(updateErr, "failed to delete job from status as it has failed or skipped", "filePath", job.FilePath)
				return updateErr
			}
			logger.Info("successfully deleted job from status as it has failed or skipped", "filePath", job.FilePath)
		} else if updateErr := patchStatus(func() {
			markForResubmission(documentProcessorCR, job)
		}); updateErr != nil {
			return updateErr
		}

	case docling.TaskStatusPending, docling.TaskStatusStarted:
		// nothing needs to be done for this job
		logger.Info("job is still pending or started", "task id", job.TaskID, "status", doclingTaskStatus, "file", job.FilePath)

	default:
		// invalid task status
		return fmt.Errorf("invalid task status received for task id: %s, status: %s, file: %s", job.TaskID, doclingTaskStatus, job.FilePath)
	}

	return nil
}

// documentWorkers caps how many raw files processDocuments handles at once,
// since it visits every file in the input stage.
const documentWorkers = 128

// statusGuard serialises a DocumentProcessor's status between concurrent
// workers, since each status patch merge-patches the whole jobs list.
type statusGuard struct {
	mu                  sync.Mutex
	client              client.Client
	documentProcessorCR *operatorv1alpha1.DocumentProcessor
	// pendingProcessed counts files added to filesProcessed but not yet patched.
	pendingProcessed int64
}

// filesProcessedBatch is how many passed-through files countProcessed collects
// before patching filesProcessed.
const filesProcessedBatch = 1000

// countProcessed adds a file to filesProcessed, patching once every
// filesProcessedBatch files.
func (g *statusGuard) countProcessed(ctx context.Context) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.pendingProcessed++
	if g.pendingProcessed < filesProcessedBatch {
		return nil
	}
	return g.patchProcessedLocked(ctx)
}

// flushProcessed patches the files countProcessed has not patched yet.
func (g *statusGuard) flushProcessed(ctx context.Context) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.pendingProcessed == 0 {
		return nil
	}
	return g.patchProcessedLocked(ctx)
}

// patchProcessedLocked requires mu. The count is reset even when the patch
// fails: the in-memory status already holds it, and the next patch that changes
// filesProcessed sends the whole value.
func (g *statusGuard) patchProcessedLocked(ctx context.Context) error {
	pending := g.pendingProcessed
	g.pendingProcessed = 0
	return controllerutils.StatusPatch(ctx, g.client, g.documentProcessorCR, func() {
		g.documentProcessorCR.Status.FilesProcessed += pending
	})
}

// passThroughFirst orders the files that pass through ahead of the ones sent to
// docling, since processDocuments stops handing out files once docling is full.
func passThroughFirst(config *operatorv1alpha1.DocumentProcessorConfig, rawFilePaths []string) []string {
	ordered := make([]string, 0, len(rawFilePaths))
	var viaDocling []string
	for _, rawFilePath := range rawFilePaths {
		if config.PassesThrough(rawFilePath) {
			ordered = append(ordered, rawFilePath)
		} else {
			viaDocling = append(viaDocling, rawFilePath)
		}
	}
	return append(ordered, viaDocling...)
}

// expectedConversion returns the converter and docling config a current
// conversion of rawFilePath records. A passed-through file records no docling
// config, so docling config changes leave it current.
func expectedConversion(config *operatorv1alpha1.DocumentProcessorConfig, rawFilePath string) (unstructured.DocumentConverter, operatorv1alpha1.DoclingConfig) {
	if config.PassesThrough(rawFilePath) {
		return unstructured.DocumentConverterPassthrough, operatorv1alpha1.DoclingConfig{}
	}
	return unstructured.DocumentConverterDocling, config.DoclingConfig
}

// storePassThrough stores the raw file's own text as its converted markdown.
func storePassThrough(ctx context.Context, fs outputStore, rawFilePath string, rawMeta *unstructured.RawFileMetadata, inputPath, outputPath string) error {
	raw, err := fs.Retrieve(ctx, rawFilePath)
	if err != nil {
		return fmt.Errorf("reading %s to pass it through: %w", rawFilePath, err)
	}
	convertedFile := unstructured.ConvertedFile{ConvertedDocument: &unstructured.ConvertedDocument{
		Metadata: &unstructured.ConvertedFileMetadata{
			RawFilePath:       rawFilePath,
			FileIdentifier:    rawMeta.UID,
			FilePath:          rawMeta.FilePath,
			FileName:          rawMeta.FileName,
			FileURL:           rawMeta.FileURL,
			SourceType:        rawMeta.SourceType,
			DocumentConverter: unstructured.DocumentConverterPassthrough,
		},
		Content: &unstructured.Content{Markdown: string(raw)},
	}}
	convertedFileBytes, err := json.Marshal(convertedFile)
	if err != nil {
		return fmt.Errorf("encoding pass-through of %s: %w", rawFilePath, err)
	}
	convertedFilePath := unstructured.RemapToOutputDir(unstructured.ConvertedFilePath(rawFilePath), inputPath, outputPath)
	if err := fs.Store(ctx, convertedFilePath, convertedFileBytes); err != nil {
		return fmt.Errorf("storing pass-through of %s: %w", rawFilePath, err)
	}
	return nil
}

// patch applies mutate to the status and persists it.
func (g *statusGuard) patch(ctx context.Context, mutate func()) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return controllerutils.StatusPatch(ctx, g.client, g.documentProcessorCR, mutate)
}

// job returns a copy of the job for filePath, or nil if there is none.
func (g *statusGuard) job(filePath string) *operatorv1alpha1.Job {
	g.mu.Lock()
	defer g.mu.Unlock()
	job := g.documentProcessorCR.GetJobByFilePath(filePath)
	if job == nil {
		return nil
	}
	jobCopy := *job
	return &jobCopy
}

// permanentlyFailing reports whether conversion of filePath has been given up.
func (g *statusGuard) permanentlyFailing(filePath string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.documentProcessorCR.IsFilePermanentlyFailing(filePath)
}

// processDocuments calls process for the raw files, documentWorkers at a time,
// and collects the errors. It stops handing out files once docling has no slot
// and reports that it did; files already handed out still finish.
func processDocuments(ctx context.Context, rawFilePaths []string, process func(rawFilePath string) error) ([]error, bool) {
	logger := log.FromContext(ctx)
	var mu sync.Mutex
	var documentProcessingErrors []error
	var doclingFull atomic.Bool
	var wg sync.WaitGroup
	workerSlots := make(chan struct{}, documentWorkers)
	handedOut := 0
	for _, rawFilePath := range rawFilePaths {
		workerSlots <- struct{}{}
		// Stop rather than continue, so the requeue polls the in-flight tasks and frees their slots.
		if doclingFull.Load() {
			<-workerSlots
			break
		}
		handedOut++
		wg.Go(func() {
			defer func() { <-workerSlots }()
			// controller-runtime recovers panics only on the reconcile goroutine.
			defer func() {
				if panicErr := recover(); panicErr != nil {
					mu.Lock()
					defer mu.Unlock()
					documentProcessingErrors = append(documentProcessingErrors,
						fmt.Errorf("processing %s panicked: %v", rawFilePath, panicErr))
				}
			}()
			err := process(rawFilePath)
			if errors.Is(err, docling.ErrSemaphoreUnavailable) {
				doclingFull.Store(true)
				return
			}
			if err != nil {
				mu.Lock()
				defer mu.Unlock()
				documentProcessingErrors = append(documentProcessingErrors, err)
				logger.Error(err, "failed to process document", "document", rawFilePath)
			}
		})
	}
	wg.Wait()
	if doclingFull.Load() {
		logger.Info("docling is at capacity, deferring the remaining documents", "remaining", len(rawFilePaths)-handedOut)
	}
	return documentProcessingErrors, doclingFull.Load()
}

func (r *DocumentProcessorReconciler) processDocument(ctx context.Context, rawFilePath string, documentProcessorCR *operatorv1alpha1.DocumentProcessor, doclingCfg *docling.DoclingConfig, inputPath, outputPath string, fs *filestore.FileStore, status *statusGuard) error {
	logger := log.FromContext(ctx)
	logger.Info("processing document", "rawFilePath", rawFilePath)

	// check if the document needs to be converted
	needsConversion, err := r.needsConversion(ctx, rawFilePath, documentProcessorCR, inputPath, outputPath, fs, status)
	if err != nil {
		logger.Error(err, "failed to check if document needs conversion")
		return err
	}
	if !needsConversion {
		logger.Info("document does not need conversion, skipping ...")
		return nil
	}

	// fetch the raw file metadata
	rawMeta, err := getRawFileMetadata(ctx, rawFilePath, fs)
	if err != nil {
		return err
	}

	if documentProcessorCR.Spec.DocumentProcessorConfig.PassesThrough(rawFilePath) {
		if err := storePassThrough(ctx, fs, rawFilePath, rawMeta, inputPath, outputPath); err != nil {
			return err
		}
		logger.Info("stored document as its own markdown", "rawFilePath", rawFilePath)
		return status.countProcessed(ctx)
	}

	// create a new job for the document
	fileURL, err := fs.GetFileURL(ctx, rawFilePath)
	if err != nil {
		logger.Error(err, "failed to get file URL")
		return err
	}
	response, err := doclingClient.ConvertFile(ctx, fileURL, *doclingCfg)
	if err != nil {
		if errors.Is(err, docling.ErrSemaphoreUnavailable) {
			return err
		}
		written, storeErr := writeFailedConversionResult(ctx, rawFilePath, rawMeta, conversionRequestFailureReason(err),
			documentProcessorCR.Spec.DocumentProcessorConfig.DoclingConfig, inputPath, outputPath, fs)
		if storeErr != nil {
			return errors.Join(err, storeErr)
		}
		if written {
			if patchErr := status.patch(ctx, func() {
				documentProcessorCR.Status.FilesProcessed++
			}); patchErr != nil {
				return errors.Join(err, patchErr)
			}
		}
		return fmt.Errorf("converting %s: %w", rawFilePath, err)
	}

	logger.Info("docling task has been accepted, adding job to status", "taskID", response.TaskID, "filePath", rawFilePath)

	if err := status.patch(ctx, func() {
		// if the job already exists, then get the conversion attempt count else set to 1
		conversionAttempt := 1
		if job := documentProcessorCR.GetJobByFilePath(rawFilePath); job != nil {
			conversionAttempt = job.Attempts + 1
		}
		documentProcessorCR.AddOrUpdateJob(operatorv1alpha1.Job{
			FilePath:          rawFilePath,
			FileIdentifier:    rawMeta.UID,
			DocumentConverter: string(unstructured.DocumentConverterDocling),
			DoclingConfig:     documentProcessorCR.Spec.DocumentProcessorConfig.DoclingConfig,
			TaskID:            response.TaskID,
			Status:            response.TaskStatus,
			CreatedOn:         time.Now().Format(time.RFC3339),
			Attempts:          conversionAttempt,
		})
	}); err != nil {
		logger.Error(err, "failed to update DocumentProcessor CR status")
		return err
	}

	return nil
}

func (*DocumentProcessorReconciler) needsConversion(ctx context.Context, rawFilePath string, documentProcessorCR *operatorv1alpha1.DocumentProcessor, inputPath, outputPath string, fs *filestore.FileStore, status *statusGuard) (bool, error) {
	logger := log.FromContext(ctx)

	logger.Info("checking if document should be converted", "filePath", rawFilePath)

	// does the raw file even exist? this is unlikely to happen, but just in case
	rawFileExists, err := fs.Exists(ctx, rawFilePath)
	if err != nil {
		return false, err
	}
	if !rawFileExists {
		err := fmt.Errorf("raw file %s does not exist", rawFilePath)
		logger.Error(err, "raw file does not exist", "filePath", rawFilePath)
		return false, err
	}

	// check whether metadata file exists
	rawMetadataFileExists, err := fs.Exists(ctx, unstructured.MetadataPath(rawFilePath))
	if err != nil {
		return false, err
	}
	if !rawMetadataFileExists {
		logger.Info("metadata file does not exist", "filePath", rawFilePath)
		return false, nil
	}

	// fetch the raw file metadata
	rawMeta, err := getRawFileMetadata(ctx, rawFilePath, fs)
	if err != nil {
		return false, err
	}
	fileUID := rawMeta.UID
	converter, doclingConfig := expectedConversion(&documentProcessorCR.Spec.DocumentProcessorConfig, rawFilePath)

	// does the converted file exist in the output directory?
	convertedFilePath := unstructured.RemapToOutputDir(
		unstructured.ConvertedFilePath(rawFilePath), inputPath, outputPath)
	convertedFileExists, err := fs.Exists(ctx, convertedFilePath)
	if err != nil {
		return false, err
	}
	if convertedFileExists {
		// if the converted file exists, then we need to check if it has the same configuration
		convertedFileRaw, err := fs.Retrieve(ctx, convertedFilePath)
		if err != nil {
			return false, err
		}

		convertedFile := unstructured.ConvertedFile{}
		err = json.Unmarshal(convertedFileRaw, &convertedFile)
		if err != nil {
			return false, err
		}
		currentConvertedFileMetadata := convertedFile.ConvertedDocument.Metadata

		fileToConvertMetadata := unstructured.ConvertedFileMetadata{
			RawFilePath:       rawFilePath,
			FileIdentifier:    fileUID,
			DocumentConverter: converter,
			DoclingConfig:     doclingConfig,
		}

		// A failure record is not a usable conversion, so it falls through to the
		// permanent-failure and job checks rather than resubmitting unconditionally.
		if convertedFile.ConvertedDocument.Content == nil {
			logger.Info("converted file is a failure record, checking whether to convert again", "filePath", rawFilePath)
		} else if currentConvertedFileMetadata.Equal(&fileToConvertMetadata) {
			logger.Info("converted file has the same configuration, no conversion needed", "filePath", rawFilePath)
			// A lost job left behind by a conversion that did finish would
			// otherwise stay in status, and keep the resource requeuing, forever.
			if job := status.job(rawFilePath); job != nil && job.TaskID == "" {
				if err := status.patch(ctx, func() {
					settleFinishedLostJob(documentProcessorCR, rawFilePath)
				}); err != nil {
					return false, fmt.Errorf("dropping stale job for converted file %s: %w", rawFilePath, err)
				}
			}
			return false, nil
		}
	}

	// let's check if the file exists in the permanently failing files list
	if status.permanentlyFailing(rawFilePath) {
		logger.Info("file is permanently failing, no conversion needed", "filePath", rawFilePath)
		return false, nil
	}

	job := status.job(rawFilePath)
	if job == nil {
		logger.Info("job does not exist for the file, it will be converted ...", "filePath", rawFilePath)
		return true, nil
	}

	fileToConvert := unstructured.ConvertedFileMetadata{
		RawFilePath:       rawFilePath,
		FileIdentifier:    fileUID,
		DocumentConverter: converter,
		DoclingConfig:     doclingConfig,
	}
	action, err := existingJobDecision(job, &fileToConvert)
	if err != nil {
		return false, err
	}
	logger.Info("checked existing job", "filePath", rawFilePath, "status", job.Status, "action", action)
	switch action {
	case jobWait:
		return false, nil
	case jobResubmit:
		return true, nil
	case jobReplace:
		if err := status.patch(ctx, func() {
			documentProcessorCR.DeleteJobByFilePath(rawFilePath)
		}); err != nil {
			return false, fmt.Errorf("deleting outdated job for %s: %w", rawFilePath, err)
		}
		return true, nil
	case jobGiveUp:
		written, err := writeFailedConversionResult(ctx, rawFilePath, rawMeta, maxConversionAttemptsReason,
			documentProcessorCR.Spec.DocumentProcessorConfig.DoclingConfig, inputPath, outputPath, fs)
		if err != nil {
			return false, err
		}
		if err := status.patch(ctx, func() {
			giveUpOnConversion(documentProcessorCR, rawFilePath, written)
		}); err != nil {
			return false, fmt.Errorf("giving up on %s: %w", rawFilePath, err)
		}
		return false, nil
	default:
		return false, fmt.Errorf("unknown job action %d for %s", action, rawFilePath)
	}
}

// giveUpOnConversion marks a file permanently failing and drops its job. The
// file is counted the first time it is given up on, not only when its record
// was just written: a retry after a failed status patch finds the same record
// already stored, and the count is what wakes downstream stages.
func giveUpOnConversion(documentProcessorCR *operatorv1alpha1.DocumentProcessor, filePath string, written bool) {
	if written || !documentProcessorCR.IsFilePermanentlyFailing(filePath) {
		documentProcessorCR.Status.FilesProcessed++
	}
	documentProcessorCR.AddPermanentlyFailingFile(filePath)
	documentProcessorCR.DeleteJobByFilePath(filePath)
}

// markForResubmission records a failed attempt: with no task id the file loop
// resubmits the job, carrying its Attempts.
func markForResubmission(documentProcessorCR *operatorv1alpha1.DocumentProcessor, job operatorv1alpha1.Job) {
	job.TaskID = ""
	job.Status = string(docling.TaskStatusFailure)
	documentProcessorCR.AddOrUpdateJob(job)
}

// partialConversionError summarises the errors docling reported for a result it
// only partly converted, or is empty if there are none. Only module names are
// kept, since the messages can carry URLs and the summary is shown to readers.
func partialConversionError(response *docling.DoclingResponse) string {
	if response.Status != docling.TaskStatusPartialSuccess || len(response.Errors) == 0 {
		return ""
	}
	var modules []string
	for _, doclingErr := range response.Errors {
		if doclingErr.ModuleName != "" && !slices.Contains(modules, doclingErr.ModuleName) {
			modules = append(modules, doclingErr.ModuleName)
		}
	}
	summary := fmt.Sprintf("partial conversion: docling reported %d error(s)", len(response.Errors))
	if len(modules) > 0 {
		summary += " in " + strings.Join(modules, ", ")
	}
	return summary
}

// settleFinishedLostJob drops a lost job whose conversion is already stored and
// counts the file, which the completion patch that should have counted it
// must have failed to do. The count change is also what wakes downstream stages.
func settleFinishedLostJob(documentProcessorCR *operatorv1alpha1.DocumentProcessor, rawFilePath string) {
	documentProcessorCR.DeleteJobByFilePath(rawFilePath)
	documentProcessorCR.Status.FilesProcessed++
}

// jobAction is what needsConversion does with a file that already has a job.
type jobAction int

const (
	// jobWait leaves a running or finished task alone.
	jobWait jobAction = iota
	// jobResubmit converts again, keeping the job so its Attempts carries forward.
	jobResubmit
	// jobReplace deletes a job for an outdated config and converts afresh.
	jobReplace
	// jobGiveUp marks a file whose failed attempts reached the limit as permanently failing.
	jobGiveUp
)

// existingJobDecision says what to do with a file that already has a job.
func existingJobDecision(
	job *operatorv1alpha1.Job, fileToConvert *unstructured.ConvertedFileMetadata,
) (jobAction, error) {
	fileInJob := unstructured.ConvertedFileMetadata{
		RawFilePath:       job.FilePath,
		FileIdentifier:    job.FileIdentifier,
		DocumentConverter: unstructured.DocumentConverter(job.DocumentConverter),
		DoclingConfig:     job.DoclingConfig,
	}
	// Config changed: a new conversion gets a fresh retry budget, so dropping Attempts is intended.
	if !fileInJob.Equal(fileToConvert) {
		return jobReplace, nil
	}

	switch job.Status {
	case string(docling.TaskStatusFailure), string(docling.TaskStatusSkipped):
		if job.Attempts >= maxDoclingConversionAttempts {
			return jobGiveUp, nil
		}
		return jobResubmit, nil
	case string(docling.TaskStatusPending), string(docling.TaskStatusStarted),
		string(docling.TaskStatusPartialSuccess), string(docling.TaskStatusSuccess):
		return jobWait, nil
	default:
		return jobWait, fmt.Errorf("invalid task status %q for task id %s", job.Status, job.TaskID)
	}
}

func getRawFileMetadata(ctx context.Context, rawFilePath string, fs *filestore.FileStore) (*unstructured.RawFileMetadata, error) {
	metaDataFileRaw, err := fs.Retrieve(ctx, unstructured.MetadataPath(rawFilePath))
	if err != nil {
		return nil, fmt.Errorf("reading metadata for %s: %w", rawFilePath, err)
	}

	metaDataFile := &unstructured.RawFileMetadata{}
	if err := json.Unmarshal(metaDataFileRaw, metaDataFile); err != nil {
		return nil, fmt.Errorf("decoding metadata for %s: %w", rawFilePath, err)
	}

	return metaDataFile, nil
}

func (r *DocumentProcessorReconciler) findDependents(ctx context.Context, obj client.Object) []reconcile.Request {
	list := &operatorv1alpha1.DocumentProcessorList{}
	if err := r.List(ctx, list, client.InNamespace(obj.GetNamespace())); err != nil {
		return nil
	}
	changedName := obj.GetName()
	var requests []reconcile.Request
	for _, item := range list.Items {
		pipelineName, err := controllerutils.ParentPipelineNameFromOwnerReference(&item)
		if err != nil {
			continue
		}
		for _, dep := range item.Spec.DependsOn {
			if controllerutils.StageCRName(pipelineName, dep.Name) == changedName {
				requests = append(requests, reconcile.Request{
					NamespacedName: types.NamespacedName{Name: item.Name, Namespace: item.Namespace},
				})
				break
			}
		}
	}
	return requests
}

// SetupWithManager registers this controller. Spec changes trigger via
// GenerationChangedPredicate, and watches on other stage types trigger a
// reconcile when an upstream dependency's status changes.
func (r *DocumentProcessorReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&operatorv1alpha1.DocumentProcessor{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Watches(&operatorv1alpha1.SourceCrawler{}, handler.EnqueueRequestsFromMapFunc(r.findDependents), builder.WithPredicates(controllerutils.FilesProcessedChangedPredicate{})).
		Watches(&operatorv1alpha1.ChunksGenerator{}, handler.EnqueueRequestsFromMapFunc(r.findDependents), builder.WithPredicates(controllerutils.FilesProcessedChangedPredicate{})).
		Watches(&operatorv1alpha1.VectorEmbeddingsGenerator{}, handler.EnqueueRequestsFromMapFunc(r.findDependents), builder.WithPredicates(controllerutils.FilesProcessedChangedPredicate{})).
		Watches(&operatorv1alpha1.DestinationSyncer{}, handler.EnqueueRequestsFromMapFunc(r.findDependents), builder.WithPredicates(controllerutils.FilesProcessedChangedPredicate{})).
		Named("documentprocessor").
		WithOptions(controller.Options{
			MaxConcurrentReconciles: controllerutils.ConcurrencyOverride(controllerutils.EnvConcurrencyDocumentProcessor),
		}).
		Complete(r)
}

// writeFailedConversionResult stores a conversion failure record and reports
// whether it wrote one. reason is shown to every reader of the pipeline, so it
// must not carry a raw error, which can name internal hosts.
func writeFailedConversionResult(ctx context.Context, rawFilePath string, rawMeta *unstructured.RawFileMetadata, reason string, doclingConfig operatorv1alpha1.DoclingConfig, inputPath, outputPath string, fs *filestore.FileStore) (bool, error) {
	failedFile := unstructured.ConvertedFile{
		ConvertedDocument: &unstructured.ConvertedDocument{
			Metadata: &unstructured.ConvertedFileMetadata{
				RawFilePath:       rawFilePath,
				FileIdentifier:    rawMeta.UID,
				FilePath:          rawMeta.FilePath,
				FileName:          rawMeta.FileName,
				FileURL:           rawMeta.FileURL,
				SourceType:        rawMeta.SourceType,
				DocumentConverter: unstructured.DocumentConverterDocling,
				DoclingConfig:     doclingConfig,
				Error:             reason,
			},
		},
	}
	failedPath := unstructured.RemapToOutputDir(rawFilePath+".json", inputPath, outputPath)
	return storeFailureRecord(ctx, fs, failedPath, failedFile, hasConvertedContent)
}

var maxConversionAttemptsReason = fmt.Sprintf("conversion failed: max attempts (%d) reached", maxDoclingConversionAttempts)

// conversionRequestFailureReason says why docling did not take a conversion
// request, without the error text itself.
func conversionRequestFailureReason(err error) string {
	if httpErr, ok := errors.AsType[*docling.DoclingHTTPError](err); ok {
		return fmt.Sprintf("conversion request rejected: docling returned HTTP %d", httpErr.StatusCode)
	}
	return "conversion request failed: docling unavailable"
}

type outputStore interface {
	Exists(ctx context.Context, filePath string) (bool, error)
	Retrieve(ctx context.Context, filePath string) ([]byte, error)
	Store(ctx context.Context, filePath string, data []byte) error
}

// storeFailureRecord writes record to filePath unless the file holds usable
// output or the same record, and reports whether it wrote. Callers count a
// write in FilesProcessed, which is what wakes the DestinationSyncer. It errors
// when it cannot check or write the file, so the caller can try again later.
func storeFailureRecord(ctx context.Context, fs outputStore, filePath string, record any, usable func([]byte) bool) (bool, error) {
	data, err := json.Marshal(record)
	if err != nil {
		return false, fmt.Errorf("marshaling failure record for %s: %w", filePath, err)
	}
	exists, err := fs.Exists(ctx, filePath)
	if err != nil {
		return false, fmt.Errorf("checking %s before recording a failure: %w", filePath, err)
	}
	if exists {
		existing, err := fs.Retrieve(ctx, filePath)
		if err != nil {
			return false, fmt.Errorf("reading %s before recording a failure: %w", filePath, err)
		}
		if usable(existing) || bytes.Equal(existing, data) {
			return false, nil
		}
	}
	if err := fs.Store(ctx, filePath, data); err != nil {
		return false, fmt.Errorf("storing failure record %s: %w", filePath, err)
	}
	return true, nil
}

func hasConvertedContent(data []byte) bool {
	var file unstructured.ConvertedFile
	return json.Unmarshal(data, &file) == nil && file.ConvertedDocument != nil && file.ConvertedDocument.Content != nil
}

func hasChunks(data []byte) bool {
	var file unstructured.ChunksFile
	return json.Unmarshal(data, &file) == nil && file.ChunksDocument != nil && file.ChunksDocument.Chunks != nil
}

func hasEmbeddings(data []byte) bool {
	var file unstructured.EmbeddingsFile
	return json.Unmarshal(data, &file) == nil && file.EmbeddingDocument != nil && file.EmbeddingDocument.Embeddings != nil
}

func (r *DocumentProcessorReconciler) handleError(ctx context.Context, documentProcessorCR *operatorv1alpha1.DocumentProcessor, err error) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	logger.Error(err, "encountered error")
	reconcileErr := err
	if err := controllerutils.StatusPatch(ctx, r.Client, documentProcessorCR, func() {
		documentProcessorCR.UpdateStatus("", reconcileErr)
	}); err != nil {
		logger.Error(err, "failed to update DocumentProcessor CR status")
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, reconcileErr
}

func copyHeaders(h map[string]string) map[string]string {
	if h == nil {
		return nil
	}
	out := make(map[string]string, len(h))
	for k, v := range h {
		out[k] = v
	}
	return out
}

func applyVLMDefaults(cr *operatorv1alpha1.DocumentProcessor) {
	if vlmAPIURL != "" && vlmModelID != "" && cr.Spec.DocumentProcessorConfig.DoclingConfig.DoPictureDescription == nil {
		enabled := true
		cr.Spec.DocumentProcessorConfig.DoclingConfig.DoPictureDescription = &enabled
	}
}

func injectAndValidateVLMConfig(cr *operatorv1alpha1.DocumentProcessor) error {
	if pictureDescriptionAPI := cr.Spec.DocumentProcessorConfig.DoclingConfig.PictureDescriptionAPI; pictureDescriptionAPI != nil {
		if vlmAPIURL != "" && pictureDescriptionAPI.URL == "" {
			pictureDescriptionAPI.URL = vlmAPIURL
		}
		if vlmModelID != "" && pictureDescriptionAPI.Params.Model == "" {
			pictureDescriptionAPI.Params.Model = vlmModelID
		}
	}

	if cr.Spec.DocumentProcessorConfig.DoclingConfig.DoPictureDescription != nil &&
		*cr.Spec.DocumentProcessorConfig.DoclingConfig.DoPictureDescription {
		api := cr.Spec.DocumentProcessorConfig.DoclingConfig.PictureDescriptionAPI
		if api == nil || api.URL == "" {
			return errors.New("VLM API URL is required for picture description but is not set in the DocumentProcessor CR or the ControllerConfig")
		}
		if api.Params.Model == "" {
			return errors.New("VLM model ID is required for picture description but is not set in the DocumentProcessor CR or the ControllerConfig vlmModelID field")
		}
	}
	return nil
}

// injectVLMEngine builds the engine half of a vlm pipeline request: model
// settings from the already-defaulted spec, address and credential from the
// ControllerConfig and its Secret. It mutates only the wire config, never the
// CR's own DoclingConfig, so that moving the service does not reconvert
// documents and no credential is persisted into an artifact.
//
// A no-op on any pipeline but "vlm", where it fails rather than skipping:
// docling would run its own bundled model and answer 200 while the artifact
// is still fingerprinted from the spec, so a later fix reconverts nothing.
func injectVLMEngine(doclingCfg *docling.DoclingConfig, modelCfg *operatorv1alpha1.VLMPipelineCustomConfig) error {
	if doclingCfg.Pipeline != operatorv1alpha1.PipelineVLM {
		return nil
	}
	if modelCfg == nil {
		return errors.New(`pipeline is "vlm" but vlm_pipeline_custom_config is not set`)
	}

	// Both fail opaquely when absent: the task ends in failure and the result
	// endpoint answers 404 without naming the field. SetDefaults fills them
	// only for catalogued models, so an alias arrives here blank.
	if modelCfg.Prompt == "" {
		return fmt.Errorf("vlm pipeline model %q has no prompt and no catalogued default; set prompt explicitly", modelCfg.Model)
	}
	if modelCfg.ResponseFormat == "" {
		return fmt.Errorf("vlm pipeline model %q has no response format and no catalogued default; set response_format explicitly", modelCfg.Model)
	}

	// Loaded once: every field below then comes from the same revision, rather
	// than risking a credential from one and an endpoint from another.
	settings := vlmPipelineCfg.Load()
	if !settings.configured() {
		return errors.New(`pipeline is "vlm" but vlmPipelineAPIURL is not set on the ControllerConfig`)
	}

	engineOptions := docling.VLMEngineOptions{
		EngineType: docling.VLMEngineTypeAPI,
		URL:        settings.apiURL,
	}
	// Only when there is one: an empty Bearer token is worse than no header.
	if settings.apiKey != "" {
		engineOptions.Headers = map[string]string{
			// The model gateway expects a Bearer token, unlike the docling
			// gateway itself, which takes the raw key.
			"Authorization": "Bearer " + settings.apiKey,
		}
	}

	doclingCfg.VLMPipelineCustomConfig = &docling.VLMPipelineCustomConfig{
		ModelSpec: docling.VLMModelSpec{
			// Docling requires a name and only echoes it back, so the model
			// id serves.
			Name:           modelCfg.Model,
			DefaultRepoID:  modelCfg.Model,
			Prompt:         modelCfg.Prompt,
			ResponseFormat: modelCfg.ResponseFormat,
		},
		EngineOptions: engineOptions,
		Scale:         parseFloat64Ptr(modelCfg.Scale),
		MaxSize:       modelCfg.MaxSize,
	}
	return nil
}

func convertPictureDescriptionAPI(api *operatorv1alpha1.PictureDescriptionAPI) *docling.PictureDescriptionAPI {
	if api == nil {
		return nil
	}
	var timeout float64
	if api.Timeout != "" {
		if v, err := strconv.ParseFloat(api.Timeout, 64); err == nil {
			timeout = v
		}
	}
	return &docling.PictureDescriptionAPI{
		URL: api.URL,
		Params: docling.PictureDescriptionAPIParams{
			Model:     api.Params.Model,
			MaxTokens: api.Params.MaxTokens,
		},
		Prompt:      api.Prompt,
		Timeout:     timeout,
		Concurrency: api.Concurrency,
		Headers:     copyHeaders(api.Headers),
	}
}

func parseFloat64Ptr(s string) *float64 {
	if s == "" {
		return nil
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return nil
	}
	return &v
}
