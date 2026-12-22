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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"time"

	"golang.org/x/sync/semaphore"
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
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/embedding"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/filestore"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/unstructured"
)

const (
	VectorEmbeddingsGeneratorControllerName = "VectorEmbeddingsGenerator"
)

type VectorEmbeddingsGeneratorReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=operator.dataverse.redhat.com,namespace=unstructured-controller-namespace,resources=vectorembeddingsgenerators,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=operator.dataverse.redhat.com,namespace=unstructured-controller-namespace,resources=vectorembeddingsgenerators/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=operator.dataverse.redhat.com,namespace=unstructured-controller-namespace,resources=vectorembeddingsgenerators/finalizers,verbs=update

func (r *VectorEmbeddingsGeneratorReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	logger.Info("reconciling", "controller", VectorEmbeddingsGeneratorControllerName)

	// check if config CR is healthy
	isHealthy, err := IsConfigCRHealthy(ctx, r.Client, req.Namespace)
	if err != nil {
		logger.Error(err, "failed to check if ControllerConfig CR is healthy")
		return ctrl.Result{}, err
	}

	if !isHealthy {
		logger.Info("ControllerConfig CR is not ready yet, will try again in a bit ...")
		return ctrl.Result{
			RequeueAfter: 10 * time.Second,
		}, nil
	}

	// get the vector embedding generation CR
	vectorEmbeddingsGeneratorCR := &operatorv1alpha1.VectorEmbeddingsGenerator{}
	if err := r.Get(ctx, req.NamespacedName, vectorEmbeddingsGeneratorCR); err != nil {
		logger.Error(err, "failed to get VectorEmbeddingsGenerator CR")
		return ctrl.Result{}, err
	}

	vectorEmbeddingsGeneratorCR = vectorEmbeddingsGeneratorCR.DeepCopy()
	vectorEmbeddingsGeneratorCR.Spec.VectorEmbeddingsGeneratorConfig.SetDefaults()

	// set status to waiting
	if err := controllerutils.StatusPatch(ctx, r.Client, vectorEmbeddingsGeneratorCR, func() {
		vectorEmbeddingsGeneratorCR.SetWaiting()
	}); err != nil {
		logger.Error(err, "failed to update VectorEmbeddingsGenerator CR status")
		return ctrl.Result{}, err
	}

	// create filestore client
	fs, err := filestore.New(ctx, dataStorageDirectory, dataStorageBucket)
	if err != nil {
		if IsAWSClientNotInitializedError(err) {
			logger.Info("ControllerConfig has not initialized AWS clients yet, will try again in a bit ...")
			return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
		}
		logger.Error(err, "failed to create the filestore client")
		return r.handleError(ctx, vectorEmbeddingsGeneratorCR, err)
	}
	pipelineName, err := controllerutils.ParentPipelineNameFromOwnerReference(vectorEmbeddingsGeneratorCR)
	if err != nil {
		return r.handleError(ctx, vectorEmbeddingsGeneratorCR, err)
	}
	inputPath := unstructured.StagePath(pipelineName, vectorEmbeddingsGeneratorCR.Spec.DependsOn[0].Name)
	outputPath := unstructured.StagePath(pipelineName, vectorEmbeddingsGeneratorCR.Spec.StageName)
	filePaths, err := fs.ListFilesInPath(ctx, inputPath)
	logger.Info("files in path", "count", len(filePaths))
	if err != nil {
		logger.Error(err, "failed to list files in path")
		return r.handleError(ctx, vectorEmbeddingsGeneratorCR, err)
	}

	limiter := embeddingRequests.Load()
	if limiter == nil {
		logger.Info("ControllerConfig has not set the embedding request limit yet, will try again in a bit ...")
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}
	filesPerUpdate, err := r.filesPerStatusUpdate(ctx, req.Namespace)
	if err != nil {
		return r.handleError(ctx, vectorEmbeddingsGeneratorCR, err)
	}
	reporter := &filesProcessedReporter{
		client:                      r.Client,
		vectorEmbeddingsGeneratorCR: vectorEmbeddingsGeneratorCR,
		filesPerUpdate:              filesPerUpdate,
	}
	embeddingErrors, err := embedChunkedFiles(ctx, fs, vectorEmbeddingsGeneratorCR, filePaths, inputPath, outputPath, limiter, reporter)
	if err != nil {
		return r.handleError(ctx, vectorEmbeddingsGeneratorCR, err)
	}

	// embedFiles has already logged each file's error, so only a summary goes up.
	if len(embeddingErrors) > 0 {
		return r.handleError(ctx, vectorEmbeddingsGeneratorCR,
			fmt.Errorf("failed to embed %d of %d chunked files", len(embeddingErrors), len(filePaths)))
	}

	// all done, let's update the status to ready
	successMessage := fmt.Sprintf("successfully reconciled vector embeddings generator: %s", vectorEmbeddingsGeneratorCR.Name)
	if err := controllerutils.StatusPatch(ctx, r.Client, vectorEmbeddingsGeneratorCR, func() {
		vectorEmbeddingsGeneratorCR.UpdateStatus(successMessage, nil)
	}); err != nil {
		logger.Error(err, "failed to update VectorEmbeddingsGenerator CR status", "namespace", vectorEmbeddingsGeneratorCR.Namespace, "name", vectorEmbeddingsGeneratorCR.Name)
		return r.handleError(ctx, vectorEmbeddingsGeneratorCR, err)
	}
	logger.Info("successfully updated VectorEmbeddingsGenerator CR status", "status", vectorEmbeddingsGeneratorCR.Status)

	return ctrl.Result{}, nil
}

// embedChunkedFiles embeds filePaths with embedAndReport on limiter.size
// workers, counting each file it embeds or records a failure for.
func embedChunkedFiles(
	ctx context.Context, fs *filestore.FileStore, vectorEmbeddingsGeneratorCR *operatorv1alpha1.VectorEmbeddingsGenerator,
	filePaths []string, inputPath, outputPath string, limiter *embeddingRequestLimiter, reporter *filesProcessedReporter,
) ([]error, error) {
	// Workers read their own copy, so the reporter's status patches never write
	// memory a worker reads.
	workerCR := vectorEmbeddingsGeneratorCR.DeepCopy()
	return embedAndReport(ctx, filePaths, limiter.size, reporter, func(chunksFilePath string) (bool, error) {
		processed, err := processChunkedFile(ctx, chunksFilePath, workerCR, inputPath, outputPath, fs, limiter)
		if err == nil {
			return processed, nil
		}
		reason := "embedding failed"
		if embedding.Unavailable(err) {
			reason = "embedding failed: embedding service unavailable"
		}
		written, storeErr := storeEmbeddingFailure(ctx, fs, workerCR, chunksFilePath, inputPath, outputPath, reason)
		// The destination syncs the failure record, so it counts as processed.
		return written, errors.Join(err, storeErr)
	})
}

// embedAndReport runs process over filePaths with embedFiles and reports each
// file process counts. It returns every file's error, and separately the error
// from adding the last files to status, which it does even when files failed.
func embedAndReport(
	ctx context.Context, filePaths []string, workers int64, reporter *filesProcessedReporter,
	process func(string) (bool, error),
) ([]error, error) {
	embeddingErrors := embedFiles(ctx, filePaths, workers, func(chunksFilePath string) error {
		counted, err := process(chunksFilePath)
		if counted {
			reporter.add(ctx)
		}
		return err
	})
	return embeddingErrors, reporter.flush(ctx)
}

// embedFiles runs process over each file on up to workers goroutines and
// returns the errors. After an error saying the embedding API is unavailable it
// hands out no more files, since every later file would fail the same way, each
// after waiting out a full retry budget; files already handed out finish.
func embedFiles(ctx context.Context, filePaths []string, workers int64, process func(string) error) []error {
	logger := log.FromContext(ctx)
	var (
		mu              sync.Mutex
		embeddingErrors []error
		unavailable     bool
		running         sync.WaitGroup
	)
	slots := make(chan struct{}, max(workers, 1))
	for index, chunksFilePath := range filePaths {
		// Checked after taking a slot: a worker records an outage before freeing
		// its slot, so with one worker no file follows the one that failed.
		slots <- struct{}{}
		mu.Lock()
		stop := unavailable
		mu.Unlock()
		if stop {
			logger.Info("embedding API is unavailable, leaving the remaining files for the next reconcile",
				"remaining", len(filePaths)-index)
			break
		}
		running.Go(func() {
			defer func() { <-slots }()
			logger.Info("processing chunked file for embedding", "file", chunksFilePath)
			err := processRecovered(process, chunksFilePath)
			if err == nil {
				return
			}
			logger.Error(err, "failed to process chunked file", "file", chunksFilePath)
			mu.Lock()
			defer mu.Unlock()
			embeddingErrors = append(embeddingErrors, err)
			if embedding.Unavailable(err) {
				unavailable = true
			}
		})
	}
	running.Wait()
	return embeddingErrors
}

// processRecovered returns a panic in process as an error. controller-runtime
// recovers panics only on the reconcile goroutine, so one on a worker would
// otherwise crash the manager.
func processRecovered(process func(string) error, chunksFilePath string) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("panic while embedding %s: %v\n%s", chunksFilePath, recovered, debug.Stack())
		}
	}()
	return process(chunksFilePath)
}

// embeddingRequestLimiter is the controller-wide cap on embedding requests in
// flight: size slots, one held per request.
type embeddingRequestLimiter struct {
	size  int64
	slots *semaphore.Weighted
}

func newEmbeddingRequestLimiter(size int64) *embeddingRequestLimiter {
	return &embeddingRequestLimiter{size: size, slots: semaphore.NewWeighted(size)}
}

// limitedEmbeddingGenerator holds one of slots for each GenerateEmbeddings call.
type limitedEmbeddingGenerator struct {
	next  embedding.EmbeddingGenerator
	slots *semaphore.Weighted
}

// GenerateEmbeddings waits for a slot, blocking until ctx is done, and frees it
// when the request returns.
func (g limitedEmbeddingGenerator) GenerateEmbeddings(
	ctx context.Context, inputs []string, encodingFormat string,
) (*embedding.EmbeddingResult, error) {
	// Blocking rather than TryAcquire: the wait is one request, seconds long.
	if err := g.slots.Acquire(ctx, 1); err != nil {
		return nil, fmt.Errorf("waiting for an embedding request slot: %w", err)
	}
	defer g.slots.Release(1)
	return g.next.GenerateEmbeddings(ctx, inputs, encodingFormat)
}

// filesProcessedReporter adds reported files to status.filesProcessed every
// filesPerUpdate files. add is safe for concurrent use.
type filesProcessedReporter struct {
	client                      client.Client
	vectorEmbeddingsGeneratorCR *operatorv1alpha1.VectorEmbeddingsGenerator
	filesPerUpdate              int64

	// mu is also held across each patch: StatusPatch has no conflict check, so
	// concurrent patches of one object would overwrite each other's counts.
	mu                           sync.Mutex
	reported, added, lastAttempt int64
}

// add reports one file and patches status once a batch has built up.
func (p *filesProcessedReporter) add(ctx context.Context) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.reported++
	if p.reported-p.lastAttempt < p.filesPerUpdate {
		return
	}
	// Moved on a failure too, so an unreachable API server is retried once per
	// batch, not on every file.
	p.lastAttempt = p.reported
	notAdded := p.reported - p.added
	if err := p.patchLocked(ctx); err != nil {
		log.FromContext(ctx).Error(err, "failed to update filesProcessed during the embedding pass", "notAdded", notAdded)
		return
	}
	log.FromContext(ctx).Info("updated filesProcessed during the embedding pass", "added", notAdded, "reportedThisPass", p.reported)
}

// flush adds every reported file not yet in status. Call it after the last add.
func (p *filesProcessedReporter) flush(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.patchLocked(ctx)
}

func (p *filesProcessedReporter) patchLocked(ctx context.Context) error {
	notAdded := p.reported - p.added
	if notAdded == 0 {
		return nil
	}
	cr := p.vectorEmbeddingsGeneratorCR
	before := cr.Status.FilesProcessed
	if err := controllerutils.StatusPatch(ctx, p.client, cr, func() {
		cr.Status.FilesProcessed += notAdded
	}); err != nil {
		// StatusPatch keeps its change when the patch fails. The files stay not
		// added, so leaving it would make the next patch add them twice.
		cr.Status.FilesProcessed = before
		return fmt.Errorf("adding %d files to filesProcessed: %w", notAdded, err)
	}
	p.added = p.reported
	return nil
}

// filesPerStatusUpdate returns how many files an embedding pass adds to status
// at a time, read from the ControllerConfig in namespace rather than a package
// variable so it cannot race the ControllerConfig reconciler.
func (r *VectorEmbeddingsGeneratorReconciler) filesPerStatusUpdate(ctx context.Context, namespace string) (int64, error) {
	controllerConfigCR := &operatorv1alpha1.ControllerConfig{}
	if err := r.Get(ctx, types.NamespacedName{
		Name:      operatorv1alpha1.ControllerConfigName,
		Namespace: namespace,
	}, controllerConfigCR); err != nil {
		return 0, fmt.Errorf("getting ControllerConfig for files per status update: %w", err)
	}
	return controllerConfigCR.Spec.VectorEmbeddingsFilesPerUpdate(), nil
}

// storeEmbeddingFailure records reason in the embeddings output so file status can report it,
// and reports whether it wrote. reason is shown to every reader of the pipeline, so it must not
// carry a raw error. A failure record has no embeddings, so needsEmbedding retries the file.
func storeEmbeddingFailure(ctx context.Context, fs outputStore, vectorEmbeddingsGeneratorCR *operatorv1alpha1.VectorEmbeddingsGenerator, chunksFilePath, inputPath, outputPath, reason string) (bool, error) {
	vegConfig := vectorEmbeddingsGeneratorCR.Spec.VectorEmbeddingsGeneratorConfig
	failedPath := unstructured.RemapToOutputDir(chunksFilePath, inputPath, outputPath)
	raw, err := fs.Retrieve(ctx, chunksFilePath)
	if err != nil {
		return false, fmt.Errorf("reading %s to record an embedding failure: %w", chunksFilePath, err)
	}
	var convertedFileMetadata *unstructured.ConvertedFileMetadata
	var chunkFileMetadata *unstructured.ChunksFileMetadata
	var chunksFile unstructured.ChunksFile
	if err := json.Unmarshal(raw, &chunksFile); err != nil {
		return false, fmt.Errorf("decoding %s to record an embedding failure: %w", chunksFilePath, err)
	}
	if chunksFile.ChunksDocument != nil {
		chunkFileMetadata = chunksFile.ChunksDocument.Metadata
		if chunkFileMetadata != nil {
			convertedFileMetadata = chunkFileMetadata.ConvertedFileMetadata
		}
	}
	failedEmbed := unstructured.EmbeddingsFile{
		EmbeddingDocument: &unstructured.EmbeddingDocument{
			Metadata: &unstructured.EmbeddingFileMetadata{
				ConvertedFileMetadata:   convertedFileMetadata,
				ChunkFileMetadata:       chunkFileMetadata,
				ModelName:               vegConfig.ModelName,
				NomicEmbedTextV15Config: vegConfig.NomicEmbedTextV15Config,
				GeminiEmbedding2Config:  vegConfig.GeminiEmbedding2Config,
				Error:                   reason,
			},
		},
	}
	return storeFailureRecord(ctx, fs, failedPath, failedEmbed, hasEmbeddings)
}

func processChunkedFile(
	ctx context.Context, chunksFilePath string, vectorEmbeddingsGeneratorCR *operatorv1alpha1.VectorEmbeddingsGenerator,
	inputPath, outputPath string, fs *filestore.FileStore, limiter *embeddingRequestLimiter,
) (bool, error) {
	logger := log.FromContext(ctx)
	logger.Info("processing chunked file", "chunksFilePath", chunksFilePath)

	chunkedFile, needsEmbedding, err := needsEmbedding(ctx, chunksFilePath, vectorEmbeddingsGeneratorCR, inputPath, outputPath, fs)
	if err != nil {
		return false, fmt.Errorf("checking whether %s needs embedding: %w", chunksFilePath, err)
	}
	if !needsEmbedding {
		logger.Info("file does not need embedding, skipping ...", "file", chunksFilePath)
		return false, nil
	}

	// Validate chunked file structure. Metadata is checked too, because
	// everything below reads the converted metadata through it.
	if chunkedFile.ChunksDocument == nil ||
		chunkedFile.ChunksDocument.Metadata == nil ||
		chunkedFile.ChunksDocument.Metadata.ConvertedFileMetadata == nil {
		return false, errors.New("invalid chunks file structure: missing required fields")
	}
	if chunkedFile.ChunksDocument.Chunks == nil || len(chunkedFile.ChunksDocument.Chunks.Text) == 0 {
		logger.Info("chunks file has no text chunks, skipping", "file", chunksFilePath)
		return false, nil
	}

	texts := make([]string, len(chunkedFile.ChunksDocument.Chunks.Text))
	copy(texts, chunkedFile.ChunksDocument.Chunks.Text)

	vegConfig := vectorEmbeddingsGeneratorCR.Spec.VectorEmbeddingsGeneratorConfig
	modelName := vegConfig.ModelName

	creds, supported := embeddingModelCredentials[Model(modelName)]
	if !supported {
		return false, fmt.Errorf("unsupported embedding model: %s", modelName)
	}

	embeddingClient := limitedEmbeddingGenerator{
		next: embedding.NewHTTPClient(&embedding.HTTPClientConfig{
			Endpoint:   creds.Endpoint,
			AuthFormat: "Bearer",
			APIKey:     creds.APIKey,
			ModelName:  modelName,
		}),
		slots: limiter.slots,
	}

	embeddingFileMetadata := &unstructured.EmbeddingFileMetadata{
		ConvertedFileMetadata:   chunkedFile.ChunksDocument.Metadata.ConvertedFileMetadata,
		ChunkFileMetadata:       chunkedFile.ChunksDocument.Metadata,
		ModelName:               modelName,
		NomicEmbedTextV15Config: vegConfig.NomicEmbedTextV15Config,
		GeminiEmbedding2Config:  vegConfig.GeminiEmbedding2Config,
	}

	var encodingFormat string
	switch modelName {
	case "gemini-embedding-2":
		encodingFormat = vegConfig.GeminiEmbedding2Config.EncodingFormat
	case "nomic-ai/nomic-embed-text-v1.5":
		encodingFormat = vegConfig.NomicEmbedTextV15Config.EncodingFormat
	default:
		return false, fmt.Errorf("unsupported model for encoding format: %s", modelName)
	}

	logger.Info("generating embeddings for chunks", "file", chunksFilePath, "chunkCount", len(texts))

	batchSize := vegConfig.BatchSize
	// Indexed by chunk, not appended to: a skipped chunk has to leave a hole,
	// or every later vector inherits the wrong chunk's provenance.
	vectors := make([][]float64, len(texts))
	var skippedChunks []int

	for batchStart := 0; batchStart < len(texts); batchStart += batchSize {
		batchEnd := min(batchStart+batchSize, len(texts))

		logger.Info("processing batch", "batchStart", batchStart, "batchEnd", batchEnd)
		skipped, err := embedRange(ctx, embeddingClient, texts, batchStart, batchEnd, encodingFormat, vectors)
		if err != nil {
			return false, fmt.Errorf("embedding chunks [%d,%d) of %s: %w",
				batchStart, batchEnd, chunksFilePath, err)
		}
		skippedChunks = append(skippedChunks, skipped...)
	}

	// Every chunk refused is a fault in the request rather than in any chunk.
	// A 400 also answers a bad encoding format, an unknown model, or a
	// gateway that meets a missing credential that way, and none of those say
	// anything about an input. Skipping them all would store an empty file,
	// report success, and never try again, because needsEmbedding compares
	// only the metadata.
	if len(texts) > 0 && len(skippedChunks) == len(texts) {
		return false, fmt.Errorf("embedding API refused all %d chunks of %s, so the request is at fault rather than the chunks",
			len(texts), chunksFilePath)
	}

	if len(skippedChunks) > 0 {
		logger.Info("chunks the model refused, absent from the embeddings file",
			"file", chunksFilePath, "skipped", len(skippedChunks), "chunks", skippedChunks)
	}

	logger.Info("successfully generated embeddings", "file", chunksFilePath,
		"embeddingCount", len(texts)-len(skippedChunks))

	// Each vector carries its chunk's provenance. A field left off here
	// cannot be recovered later: the chunks document is nested in the same
	// file, but each entry is read on its own and cannot reach it.
	chunkedFilePath := chunkedFile.ChunksDocument.Metadata.ConvertedFileMetadata.RawFilePath
	embeddings := make([]*unstructured.Embeddings, 0, len(vectors)-len(skippedChunks))
	for i, embeddingVector := range vectors {
		if embeddingVector == nil {
			continue
		}
		chunk := chunkedFile.ChunksDocument.Chunks.At(i)
		embeddings = append(embeddings, &unstructured.Embeddings{
			Text:      texts[i],
			Embedding: embeddingVector,
			ChunkID:   unstructured.ChunkID{FilePath: chunkedFilePath, Index: i}.String(),
			RawText:   chunk.RawText,
			BlockIDs:  chunk.BlockIDs,
			Regions:   chunk.Regions,
		})
	}

	// Create the complete embeddings file structure
	embeddingsFile := &unstructured.EmbeddingsFile{
		ChunksDocument: chunkedFile.ChunksDocument,
		EmbeddingDocument: &unstructured.EmbeddingDocument{
			Metadata:   embeddingFileMetadata,
			Embeddings: embeddings,
		},
	}

	embeddingsFileBytes, err := json.Marshal(embeddingsFile)
	if err != nil {
		return false, fmt.Errorf("encoding embeddings for %s: %w", chunksFilePath, err)
	}

	embeddingsFilePath := unstructured.RemapToOutputDir(chunksFilePath, inputPath, outputPath)
	logger.Info("storing embedded file", "embeddingsFilePath", embeddingsFilePath)
	if err := fs.Store(ctx, embeddingsFilePath, embeddingsFileBytes); err != nil {
		return false, fmt.Errorf("storing embeddings for %s: %w", chunksFilePath, err)
	}

	logger.Info("successfully processed and stored embedded file", "file", chunksFilePath, "embeddingsFile", embeddingsFilePath)
	return true, nil
}

// embedRange fills vectors[start:end] from a single request.
//
// A terminal rejection is bisected rather than returned: the API rejects the
// whole request for one unembeddable input, and the rest of the range is still
// good. Only a rejection of the input itself is bisected; anything else, a bad
// credential above all, would otherwise skip every chunk in the file and store
// that as a success. Returns the chunk indices it had to give up on.
func embedRange(
	ctx context.Context, embeddingClient embedding.EmbeddingGenerator,
	texts []string, start, end int, encodingFormat string, vectors [][]float64,
) ([]int, error) {
	logger := log.FromContext(ctx)

	result, err := embeddingClient.GenerateEmbeddings(ctx, texts[start:end], encodingFormat)
	if err == nil {
		if len(result.Embeddings) != end-start {
			return nil, fmt.Errorf("embedding count mismatch for chunks [%d,%d): got %d",
				start, end, len(result.Embeddings))
		}
		// An empty vector in a 200 would be dropped by the caller's output
		// loop without being counted as skipped, so the file would lose a
		// chunk while the log still reported it embedded.
		for offset, vector := range result.Embeddings {
			if len(vector) == 0 {
				return nil, fmt.Errorf("embedding API returned no vector for chunk %d", start+offset)
			}
		}
		copy(vectors[start:end], result.Embeddings)
		return nil, nil
	}

	var apiErr *embedding.APIError
	if !errors.As(err, &apiErr) || !apiErr.InputRejected() {
		return nil, err
	}

	if end-start == 1 {
		logger.Info("embedding API rejected this chunk, skipping it",
			"chunk", start, "reason", err.Error())
		return []int{start}, nil
	}

	mid := start + (end-start)/2
	skippedLeft, err := embedRange(ctx, embeddingClient, texts, start, mid, encodingFormat, vectors)
	if err != nil {
		return nil, err
	}
	skippedRight, err := embedRange(ctx, embeddingClient, texts, mid, end, encodingFormat, vectors)
	if err != nil {
		return nil, err
	}
	return append(skippedLeft, skippedRight...), nil
}

// needsEmbedding reports whether chunksFilePath has to be embedded, and returns
// the chunks file it decoded so the caller does not read it again.
func needsEmbedding(
	ctx context.Context, chunksFilePath string, vectorEmbeddingsGeneratorCR *operatorv1alpha1.VectorEmbeddingsGenerator,
	inputPath, outputPath string, fs *filestore.FileStore,
) (*unstructured.ChunksFile, bool, error) {
	logger := log.FromContext(ctx)
	logger.Info("checking if file needs embedding", "file", chunksFilePath)

	chunksFileExists, err := fs.Exists(ctx, chunksFilePath)
	if err != nil {
		return nil, false, err
	}
	if !chunksFileExists {
		return nil, false, fmt.Errorf("chunked file %s does not exist", chunksFilePath)
	}

	chunkedFileRaw, err := fs.Retrieve(ctx, chunksFilePath)
	if err != nil {
		return nil, false, err
	}

	chunkedFile := &unstructured.ChunksFile{}
	if err := json.Unmarshal(chunkedFileRaw, &chunkedFile); err != nil {
		return nil, false, err
	}

	if chunkedFile.ChunksDocument != nil && chunkedFile.ChunksDocument.Chunks == nil {
		logger.Info("chunks file has no chunks (upstream failure), skipping embedding", "file", chunksFilePath)
		return chunkedFile, false, nil
	}

	embeddingsFilePath := unstructured.RemapToOutputDir(chunksFilePath, inputPath, outputPath)
	logger.Info("embeddings file path", "embeddingsFilePath", embeddingsFilePath)
	embeddingsFileExists, err := fs.Exists(ctx, embeddingsFilePath)
	if err != nil {
		return nil, false, err
	}

	if embeddingsFileExists {
		embeddingsFileRaw, err := fs.Retrieve(ctx, embeddingsFilePath)
		if err != nil {
			return nil, false, err
		}

		currentEmbeddedFile := &unstructured.EmbeddingsFile{}
		if err := json.Unmarshal(embeddingsFileRaw, &currentEmbeddedFile); err != nil {
			logger.Info("embeddings file exists but cannot be parsed, will re-embed", "file", chunksFilePath, "error", err)
			return chunkedFile, true, nil
		}

		// Check if the embedded file structure is valid
		if currentEmbeddedFile.EmbeddingDocument == nil || currentEmbeddedFile.EmbeddingDocument.Metadata == nil {
			logger.Info("embeddings file exists but has invalid structure, will re-embed", "file", chunksFilePath)
			return chunkedFile, true, nil
		}

		fileToEmbedMetadata := &unstructured.EmbeddingFileMetadata{
			ConvertedFileMetadata:   chunkedFile.ChunksDocument.Metadata.ConvertedFileMetadata,
			ChunkFileMetadata:       chunkedFile.ChunksDocument.Metadata,
			ModelName:               vectorEmbeddingsGeneratorCR.Spec.VectorEmbeddingsGeneratorConfig.ModelName,
			NomicEmbedTextV15Config: vectorEmbeddingsGeneratorCR.Spec.VectorEmbeddingsGeneratorConfig.NomicEmbedTextV15Config,
			GeminiEmbedding2Config:  vectorEmbeddingsGeneratorCR.Spec.VectorEmbeddingsGeneratorConfig.GeminiEmbedding2Config,
		}

		if currentEmbeddedFile.EmbeddingDocument.Embeddings == nil {
			logger.Info("embeddings file exists but has no embeddings (previous failure), re-embedding", "file", chunksFilePath)
			return chunkedFile, true, nil
		}

		if currentEmbeddedFile.EmbeddingDocument.Metadata.Equal(fileToEmbedMetadata) {
			logger.Info("embeddings file has the same configuration, no embedding needed", "file", chunksFilePath)
			return chunkedFile, false, nil
		}

		logger.Info("embeddings file exists but with different configuration, will re-embed", "file", chunksFilePath)
	}

	logger.Info("file needs embedding", "file", chunksFilePath)
	return chunkedFile, true, nil
}

func (r *VectorEmbeddingsGeneratorReconciler) handleError(ctx context.Context, vectorEmbeddingsGeneratorCR *operatorv1alpha1.VectorEmbeddingsGenerator, err error) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	logger.Error(err, "encountered error")
	reconcileErr := err
	if updateErr := controllerutils.StatusPatch(ctx, r.Client, vectorEmbeddingsGeneratorCR, func() {
		vectorEmbeddingsGeneratorCR.UpdateStatus("", reconcileErr)
	}); updateErr != nil {
		logger.Error(updateErr, "failed to update VectorEmbeddingsGenerator CR status")
		return ctrl.Result{}, updateErr
	}
	return ctrl.Result{}, reconcileErr
}

func (r *VectorEmbeddingsGeneratorReconciler) findDependents(ctx context.Context, obj client.Object) []reconcile.Request {
	list := &operatorv1alpha1.VectorEmbeddingsGeneratorList{}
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

// SetupWithManager sets up the controller with the Manager.
func (r *VectorEmbeddingsGeneratorReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&operatorv1alpha1.VectorEmbeddingsGenerator{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Watches(&operatorv1alpha1.SourceCrawler{}, handler.EnqueueRequestsFromMapFunc(r.findDependents), builder.WithPredicates(controllerutils.FilesProcessedChangedPredicate{})).
		Watches(&operatorv1alpha1.DocumentProcessor{}, handler.EnqueueRequestsFromMapFunc(r.findDependents), builder.WithPredicates(controllerutils.FilesProcessedChangedPredicate{})).
		Watches(&operatorv1alpha1.ChunksGenerator{}, handler.EnqueueRequestsFromMapFunc(r.findDependents), builder.WithPredicates(controllerutils.FilesProcessedChangedPredicate{})).
		Watches(&operatorv1alpha1.DestinationSyncer{}, handler.EnqueueRequestsFromMapFunc(r.findDependents), builder.WithPredicates(controllerutils.FilesProcessedChangedPredicate{})).
		WithOptions(controller.Options{
			MaxConcurrentReconciles: controllerutils.ConcurrencyOverride(controllerutils.EnvConcurrencyVectorEmbeddingsGenerator),
		}).
		Complete(r)
}
