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
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1alpha1 "github.com/redhat-data-and-ai/unstructured-data-controller/api/v1alpha1"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/docling"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/unstructured"
)

func TestMarkLostJobs(t *testing.T) {
	pending := string(docling.TaskStatusPending)
	tests := []struct {
		name     string
		attempts int
	}{
		{name: "under the limit keeps the job for resubmission", attempts: 1},
		// Giving up here would skip the check that a conversion stored before
		// the loss gets counted; the limit is applied at resubmission instead.
		{name: "at the limit still keeps the job", attempts: maxDoclingConversionAttempts},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			lost := operatorv1alpha1.Job{FilePath: "a.pdf", TaskID: "dead-task", Status: pending, Attempts: test.attempts}
			unrelated := operatorv1alpha1.Job{FilePath: "b.pdf", TaskID: "live-task", Status: pending, Attempts: 1}
			documentProcessorCR := &operatorv1alpha1.DocumentProcessor{}
			documentProcessorCR.Status.Jobs = []operatorv1alpha1.Job{lost, unrelated}

			markLostJobs(context.Background(), documentProcessorCR, []operatorv1alpha1.Job{lost})

			assert.Equal(t, unrelated, *documentProcessorCR.GetJobByFilePath("b.pdf"), "unrelated job must be untouched")
			assert.False(t, documentProcessorCR.IsFilePermanentlyFailing("a.pdf"))
			job := documentProcessorCR.GetJobByFilePath("a.pdf")
			require.NotNil(t, job)
			assert.Empty(t, job.TaskID, "a lost task id must be cleared so it is never polled again")
			assert.Equal(t, string(docling.TaskStatusFailure), job.Status)
			assert.Equal(t, test.attempts, job.Attempts, "the attempt count must carry forward")
		})
	}
}

func TestExistingJobDecision(t *testing.T) {
	file := unstructured.ConvertedFileMetadata{
		RawFilePath:       "a.pdf",
		FileIdentifier:    "uid-1",
		DocumentConverter: unstructured.DocumentConverterDocling,
	}
	jobFor := func(status, fileIdentifier string, attempts int) *operatorv1alpha1.Job {
		return &operatorv1alpha1.Job{
			FilePath:          "a.pdf",
			FileIdentifier:    fileIdentifier,
			DocumentConverter: string(unstructured.DocumentConverterDocling),
			TaskID:            "task-1",
			Status:            status,
			Attempts:          attempts,
		}
	}
	failure, skipped := string(docling.TaskStatusFailure), string(docling.TaskStatusSkipped)

	tests := []struct {
		name       string
		job        *operatorv1alpha1.Job
		wantAction jobAction
		wantErr    string
	}{
		{name: "failed under the limit is resubmitted", job: jobFor(failure, "uid-1", 1), wantAction: jobResubmit},
		{name: "skipped under the limit is resubmitted", job: jobFor(skipped, "uid-1", 1), wantAction: jobResubmit},
		{name: "failed at the limit is given up on",
			job: jobFor(failure, "uid-1", maxDoclingConversionAttempts), wantAction: jobGiveUp},
		{name: "skipped at the limit is given up on",
			job: jobFor(skipped, "uid-1", maxDoclingConversionAttempts), wantAction: jobGiveUp},
		{name: "pending is left to finish", job: jobFor(string(docling.TaskStatusPending), "uid-1", 1), wantAction: jobWait},
		{name: "started is left to finish", job: jobFor(string(docling.TaskStatusStarted), "uid-1", 1), wantAction: jobWait},
		{name: "succeeded needs nothing", job: jobFor(string(docling.TaskStatusSuccess), "uid-1", 1), wantAction: jobWait},
		{name: "changed file identity replaces the job, even at the limit",
			job: jobFor(failure, "uid-2", maxDoclingConversionAttempts), wantAction: jobReplace},
		{name: "unknown status is an error naming the task", job: jobFor("bogus", "uid-1", 1),
			wantErr: `invalid task status "bogus" for task id task-1`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			action, err := existingJobDecision(test.job, &file)
			if test.wantErr != "" {
				require.EqualError(t, err, test.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.wantAction, action)
		})
	}
}

// TestLostLastAttemptWithAStoredConversion covers the completion patch failing
// on the final attempt and docling then losing the task. The stored conversion
// must be counted once and the file must not be marked permanently failing.
func TestLostLastAttemptWithAStoredConversion(t *testing.T) {
	documentProcessorCR := &operatorv1alpha1.DocumentProcessor{}
	documentProcessorCR.Status.FilesProcessed = 4
	lost := operatorv1alpha1.Job{FilePath: "a.pdf", TaskID: "dead-task",
		Status: string(docling.TaskStatusPending), Attempts: maxDoclingConversionAttempts}
	documentProcessorCR.Status.Jobs = []operatorv1alpha1.Job{lost}

	// reconcileInFlightJobs on the 404, then needsConversion finding the stored file.
	markLostJobs(context.Background(), documentProcessorCR, []operatorv1alpha1.Job{lost})
	require.False(t, documentProcessorCR.IsFilePermanentlyFailing("a.pdf"),
		"the file must not be given up on before the stored conversion is seen")
	settleFinishedLostJob(documentProcessorCR, "a.pdf")

	assert.Equal(t, int64(5), documentProcessorCR.Status.FilesProcessed, "counted exactly once")
	assert.Nil(t, documentProcessorCR.GetJobByFilePath("a.pdf"))
	assert.False(t, documentProcessorCR.IsFilePermanentlyFailing("a.pdf"))
}

func TestSettleFinishedLostJob(t *testing.T) {
	documentProcessorCR := &operatorv1alpha1.DocumentProcessor{}
	documentProcessorCR.Status.FilesProcessed = 4
	documentProcessorCR.Status.Jobs = []operatorv1alpha1.Job{
		{FilePath: "a.pdf", Status: string(docling.TaskStatusFailure), Attempts: 1},
		{FilePath: "b.pdf", TaskID: "live-task", Status: string(docling.TaskStatusPending), Attempts: 1},
	}

	settleFinishedLostJob(documentProcessorCR, "a.pdf")

	assert.Nil(t, documentProcessorCR.GetJobByFilePath("a.pdf"), "the settled job must be removed")
	assert.NotNil(t, documentProcessorCR.GetJobByFilePath("b.pdf"), "an unrelated job must be kept")
	assert.Equal(t, int64(5), documentProcessorCR.Status.FilesProcessed,
		"the stored conversion must be counted, or downstream stages are never woken for it")
}

// A partial result with errors is retried like a failure, and its summary,
// shown to pipeline readers, never carries docling's own messages.
func TestPartialConversionError(t *testing.T) {
	rateLimited := docling.DoclingError{ModuleName: "VlmPipeline",
		ErrorMessage: "VLM inference failed: HTTP 429 at http://vlm.example.com:8000"}
	tests := []struct {
		name     string
		response docling.DoclingResponse
		want     string
	}{
		{"a full success", docling.DoclingResponse{Status: docling.TaskStatusSuccess}, ""},
		{"a partial success with no errors",
			docling.DoclingResponse{Status: docling.TaskStatusPartialSuccess}, ""},
		{"a partial success with errors names each module once", docling.DoclingResponse{
			Status: docling.TaskStatusPartialSuccess, Errors: []docling.DoclingError{rateLimited, rateLimited}},
			"partial conversion: docling reported 2 error(s) in VlmPipeline"},
		{"errors with no module are still counted", docling.DoclingResponse{
			Status: docling.TaskStatusPartialSuccess, Errors: []docling.DoclingError{{ErrorMessage: "x"}}},
			"partial conversion: docling reported 1 error(s)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, partialConversionError(&test.response))
		})
	}
}

// A retried attempt keeps its count and is resubmitted, not polled again.
func TestMarkForResubmission(t *testing.T) {
	job := operatorv1alpha1.Job{FilePath: "a.pdf", TaskID: "task-1",
		Status: string(docling.TaskStatusPartialSuccess), Attempts: 1}
	documentProcessorCR := &operatorv1alpha1.DocumentProcessor{}
	documentProcessorCR.Status.Jobs = []operatorv1alpha1.Job{job}

	markForResubmission(documentProcessorCR, job)

	retried := documentProcessorCR.GetJobByFilePath("a.pdf")
	require.NotNil(t, retried)
	assert.Empty(t, retried.TaskID)
	assert.Equal(t, 1, retried.Attempts)
	action, err := existingJobDecision(retried, &unstructured.ConvertedFileMetadata{RawFilePath: "a.pdf"})
	require.NoError(t, err)
	assert.Equal(t, jobResubmit, action)
}

// A job whose record could not be stored at the attempt limit is never polled
// again, and the next pass gives up on it, which retries the record.
func TestMarkForResubmissionAtTheLimitGivesUp(t *testing.T) {
	job := operatorv1alpha1.Job{FilePath: "a.pdf", TaskID: "task-1",
		Status: string(docling.TaskStatusFailure), Attempts: maxDoclingConversionAttempts}
	documentProcessorCR := &operatorv1alpha1.DocumentProcessor{}
	documentProcessorCR.Status.Jobs = []operatorv1alpha1.Job{job}

	markForResubmission(documentProcessorCR, job)

	retried := documentProcessorCR.GetJobByFilePath("a.pdf")
	require.NotNil(t, retried)
	assert.Empty(t, retried.TaskID)
	action, err := existingJobDecision(retried, &unstructured.ConvertedFileMetadata{RawFilePath: "a.pdf"})
	require.NoError(t, err)
	assert.Equal(t, jobGiveUp, action)
}

// A file is counted the first time it is given up on, even when an attempt whose
// status patch failed already stored its record, and not again after.
func TestGiveUpOnConversion(t *testing.T) {
	tests := []struct {
		name           string
		alreadyFailing bool
		written        bool
		wantCount      int64
	}{
		{"first give-up with a freshly written record", false, true, 1},
		{"first give-up after a failed patch, record already stored", false, false, 1},
		{"given up on before, record unchanged", true, false, 0},
		{"given up on before, record rewritten", true, true, 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			documentProcessorCR := &operatorv1alpha1.DocumentProcessor{}
			documentProcessorCR.Status.Jobs = []operatorv1alpha1.Job{{FilePath: "a.pdf"}}
			if test.alreadyFailing {
				documentProcessorCR.AddPermanentlyFailingFile("a.pdf")
			}

			giveUpOnConversion(documentProcessorCR, "a.pdf", test.written)

			assert.Equal(t, test.wantCount, documentProcessorCR.Status.FilesProcessed)
			assert.True(t, documentProcessorCR.IsFilePermanentlyFailing("a.pdf"))
			assert.Nil(t, documentProcessorCR.GetJobByFilePath("a.pdf"))
		})
	}
}

func TestProcessDocuments(t *testing.T) {
	conversionFailed := errors.New("conversion failed")
	files := []string{"a.pdf", "b.pdf", "c.pdf"}
	tests := []struct {
		name       string
		results    map[string]error
		wantErrors []error
	}{
		{
			name:    "visits every file when docling has room",
			results: map[string]error{},
		},
		{
			name:       "keeps going past a failed file",
			results:    map[string]error{"a.pdf": conversionFailed},
			wantErrors: []error{conversionFailed},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var mu sync.Mutex
			var processed []string
			gotErrors, gotFull := processDocuments(context.Background(), files, func(rawFilePath string) error {
				mu.Lock()
				defer mu.Unlock()
				processed = append(processed, rawFilePath)
				return test.results[rawFilePath]
			})

			assert.ElementsMatch(t, files, processed)
			assert.Equal(t, test.wantErrors, gotErrors)
			assert.False(t, gotFull)
		})
	}
}

func TestProcessDocumentsStopsHandingOutFilesOnceDoclingIsFull(t *testing.T) {
	files := make([]string, 10*documentWorkers)
	for i := range files {
		files[i] = fmt.Sprintf("%d.pdf", i)
	}
	var processed atomic.Int32

	gotErrors, gotFull := processDocuments(context.Background(), files, func(string) error {
		processed.Add(1)
		return docling.ErrSemaphoreUnavailable
	})

	// A worker records that docling is full before freeing its slot, so the
	// next file handed out is the first to see it.
	assert.LessOrEqual(t, int(processed.Load()), documentWorkers)
	assert.Empty(t, gotErrors)
	assert.True(t, gotFull)
}

func TestProcessDocumentsRunsUpToDocumentWorkersAtOnce(t *testing.T) {
	files := make([]string, 2*documentWorkers)
	for i := range files {
		files[i] = fmt.Sprintf("%d.pdf", i)
	}
	var inFlight, maxInFlight, arrived atomic.Int32
	allArrived := make(chan struct{})
	var closeOnce sync.Once

	gotErrors, gotFull := processDocuments(context.Background(), files, func(string) error {
		current := inFlight.Add(1)
		defer inFlight.Add(-1)
		for {
			highest := maxInFlight.Load()
			if current <= highest || maxInFlight.CompareAndSwap(highest, current) {
				break
			}
		}
		// Held until a full set of workers is running, so a sequential loop times out.
		if arrived.Add(1) == documentWorkers {
			closeOnce.Do(func() { close(allArrived) })
		}
		select {
		case <-allArrived:
		case <-time.After(2 * time.Second):
		}
		return nil
	})

	assert.Equal(t, int32(documentWorkers), maxInFlight.Load())
	assert.Empty(t, gotErrors)
	assert.False(t, gotFull)
}

func TestProcessDocumentsReturnsAPanicAsAnError(t *testing.T) {
	var processed atomic.Int32

	gotErrors, gotFull := processDocuments(context.Background(), []string{"a.pdf", "b.pdf", "c.pdf"},
		func(rawFilePath string) error {
			processed.Add(1)
			if rawFilePath == "b.pdf" {
				panic("boom")
			}
			return nil
		})

	require.Len(t, gotErrors, 1)
	assert.ErrorContains(t, gotErrors[0], "processing b.pdf panicked: boom")
	assert.Equal(t, int32(3), processed.Load())
	assert.False(t, gotFull)
}

// jobsStatusClient serves Status() from its jobsStatusRecorder.
type jobsStatusClient struct {
	client.Client
	writer *jobsStatusRecorder
}

func (c jobsStatusClient) Status() client.SubResourceWriter { return c.writer }

// jobsStatusRecorder keeps the jobs list each status patch would persist.
type jobsStatusRecorder struct {
	client.SubResourceWriter
	mu        sync.Mutex
	err       error
	persisted [][]operatorv1alpha1.Job
	// filesProcessed holds the filesProcessed each successful patch would persist.
	filesProcessed []int64
}

func (s *jobsStatusRecorder) Patch(
	_ context.Context, obj client.Object, _ client.Patch, _ ...client.SubResourcePatchOption,
) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	// A merge patch replaces the whole list, so this is what the server stores.
	status := obj.(*operatorv1alpha1.DocumentProcessor).Status
	s.persisted = append(s.persisted, append([]operatorv1alpha1.Job(nil), status.Jobs...))
	s.filesProcessed = append(s.filesProcessed, status.FilesProcessed)
	return nil
}

func TestReconcileInFlightJobsPollsEveryJobAtOnce(t *testing.T) {
	pending := string(docling.TaskStatusPending)
	failed := string(docling.TaskStatusFailure)
	// Each poll is held until every job's poll has arrived, so a sequential
	// sweep times out instead of passing.
	polled := map[string]bool{"task-a": true, "task-b": true, "task-lost": true, "task-garbled": true}
	var arrived, sawEveryPoll atomic.Int32
	allArrived := make(chan struct{})
	var closeOnce sync.Once
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		taskID := strings.TrimPrefix(r.URL.Path, "/v1/status/poll/")
		if !polled[taskID] {
			t.Errorf("unexpected request %s", r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if arrived.Add(1) == int32(len(polled)) {
			closeOnce.Do(func() { close(allArrived) })
		}
		select {
		case <-allArrived:
			sawEveryPoll.Add(1)
		case <-time.After(2 * time.Second):
		}
		if taskID == "task-lost" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		body := `{"task_status":"failure"}`
		if taskID == "task-garbled" {
			body = "not json"
		}
		if _, writeErr := w.Write([]byte(body)); writeErr != nil {
			t.Errorf("writing poll response: %v", writeErr)
		}
	}))
	t.Cleanup(server.Close)
	previousClient := doclingClient
	doclingClient = docling.NewClientFromURL(&docling.ClientConfig{
		URL: server.URL, MaxConcurrentRequests: 10, HTTPTimeout: 10 * time.Second})
	t.Cleanup(func() { doclingClient = previousClient })

	documentProcessorCR := &operatorv1alpha1.DocumentProcessor{}
	documentProcessorCR.Status.Jobs = []operatorv1alpha1.Job{
		{FilePath: "a.pdf", TaskID: "task-a", Status: pending, Attempts: 1},
		{FilePath: "b.pdf", TaskID: "task-b", Status: pending, Attempts: 1},
		{FilePath: "lost.pdf", TaskID: "task-lost", Status: pending, Attempts: 1},
		{FilePath: "garbled.pdf", TaskID: "task-garbled", Status: pending, Attempts: 1},
		{FilePath: "awaiting.pdf", Status: failed, Attempts: 1},
	}
	recorder := &jobsStatusRecorder{}
	reconciler := &DocumentProcessorReconciler{Client: jobsStatusClient{writer: recorder}}

	jobErrors, err := reconciler.reconcileInFlightJobs(context.Background(), documentProcessorCR, "in", "out", nil)
	require.NoError(t, err)

	assert.Equal(t, int32(len(polled)), sawEveryPoll.Load(), "jobs were not polled concurrently")
	require.Len(t, jobErrors, 1)
	assert.ErrorContains(t, jobErrors[0], "failed to decode response")
	assert.ElementsMatch(t, []operatorv1alpha1.Job{
		{FilePath: "a.pdf", Status: failed, Attempts: 1},
		{FilePath: "b.pdf", Status: failed, Attempts: 1},
		{FilePath: "lost.pdf", Status: failed, Attempts: 1},
		{FilePath: "garbled.pdf", TaskID: "task-garbled", Status: pending, Attempts: 1},
		{FilePath: "awaiting.pdf", Status: failed, Attempts: 1},
	}, documentProcessorCR.Status.Jobs)
	// One patch per failed job, then one for the lost job. The second failed
	// job's patch must still carry the first one's update.
	require.Len(t, recorder.persisted, 3)
	for _, job := range recorder.persisted[1] {
		if job.FilePath == "a.pdf" || job.FilePath == "b.pdf" {
			assert.Empty(t, job.TaskID, "the update for %s was overwritten", job.FilePath)
		}
	}
	assert.Equal(t, documentProcessorCR.Status.Jobs, recorder.persisted[2])
}

func TestReconcileInFlightJobsReturnsAPanicAsAnError(t *testing.T) {
	previousClient := doclingClient
	doclingClient = nil
	t.Cleanup(func() { doclingClient = previousClient })
	job := operatorv1alpha1.Job{FilePath: "a.pdf", TaskID: "task-a", Status: string(docling.TaskStatusPending), Attempts: 1}
	documentProcessorCR := &operatorv1alpha1.DocumentProcessor{}
	documentProcessorCR.Status.Jobs = []operatorv1alpha1.Job{job}
	reconciler := &DocumentProcessorReconciler{Client: jobsStatusClient{writer: &jobsStatusRecorder{}}}

	jobErrors, err := reconciler.reconcileInFlightJobs(context.Background(), documentProcessorCR, "in", "out", nil)

	require.NoError(t, err)
	require.Len(t, jobErrors, 1)
	assert.ErrorContains(t, jobErrors[0], "reconciling job for a.pdf panicked")
	assert.Equal(t, []operatorv1alpha1.Job{job}, documentProcessorCR.Status.Jobs)
}

func TestStatusGuardPatchesFromManyWorkersWithoutLosingAny(t *testing.T) {
	documentProcessorCR := &operatorv1alpha1.DocumentProcessor{}
	recorder := &jobsStatusRecorder{}
	status := &statusGuard{client: jobsStatusClient{writer: recorder}, documentProcessorCR: documentProcessorCR}
	const workers = 50

	var wg sync.WaitGroup
	for i := range workers {
		wg.Go(func() {
			assert.NoError(t, status.patch(context.Background(), func() {
				documentProcessorCR.AddOrUpdateJob(operatorv1alpha1.Job{FilePath: fmt.Sprintf("%d.pdf", i)})
			}))
		})
	}
	wg.Wait()

	assert.Len(t, documentProcessorCR.Status.Jobs, workers)
	require.Len(t, recorder.persisted, workers)
	assert.Len(t, recorder.persisted[workers-1], workers, "a concurrent patch overwrote another")
}

func TestStatusGuardPatchReturnsTheAPIError(t *testing.T) {
	patchFailed := errors.New("patch failed")
	status := &statusGuard{
		client:              jobsStatusClient{writer: &jobsStatusRecorder{err: patchFailed}},
		documentProcessorCR: &operatorv1alpha1.DocumentProcessor{},
	}

	assert.ErrorIs(t, status.patch(context.Background(), func() {}), patchFailed)
}

func TestStatusGuardReads(t *testing.T) {
	documentProcessorCR := &operatorv1alpha1.DocumentProcessor{}
	documentProcessorCR.Status.Jobs = []operatorv1alpha1.Job{{FilePath: "a.pdf", TaskID: "task-a", Attempts: 1}}
	documentProcessorCR.Status.PermanentlyFailingFiles = []string{"failing.pdf"}
	status := &statusGuard{documentProcessorCR: documentProcessorCR}

	job := status.job("a.pdf")
	require.NotNil(t, job)
	assert.Equal(t, "task-a", job.TaskID)
	job.Attempts = 99
	assert.Equal(t, 1, documentProcessorCR.Status.Jobs[0].Attempts, "job returned the status entry, not a copy")
	assert.Nil(t, status.job("missing.pdf"))

	assert.True(t, status.permanentlyFailing("failing.pdf"))
	assert.False(t, status.permanentlyFailing("a.pdf"))
}

func TestPassThroughFirst(t *testing.T) {
	config := &operatorv1alpha1.DocumentProcessorConfig{PassThroughFormats: []string{"md"}}

	got := passThroughFirst(config, []string{"a.pdf", "b.md", "c.docx", "d.markdown"})

	assert.Equal(t, []string{"b.md", "d.markdown", "a.pdf", "c.docx"}, got)
	assert.Equal(t, []string{"a.pdf", "b.md"}, passThroughFirst(&operatorv1alpha1.DocumentProcessorConfig{},
		[]string{"a.pdf", "b.md"}), "order must not change when nothing passes through")
}

func TestExpectedConversion(t *testing.T) {
	doclingConfig := operatorv1alpha1.DoclingConfig{FromFormats: []string{"pdf"}}
	config := &operatorv1alpha1.DocumentProcessorConfig{DoclingConfig: doclingConfig, PassThroughFormats: []string{"md"}}
	tests := []struct {
		name              string
		rawFilePath       string
		wantConverter     unstructured.DocumentConverter
		wantDoclingConfig operatorv1alpha1.DoclingConfig
	}{
		{name: "a listed format records pass-through and no docling config", rawFilePath: "a.md",
			wantConverter: unstructured.DocumentConverterPassthrough},
		{name: "any other format records docling and its config", rawFilePath: "a.pdf",
			wantConverter: unstructured.DocumentConverterDocling, wantDoclingConfig: doclingConfig},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			converter, gotDoclingConfig := expectedConversion(config, test.rawFilePath)

			assert.Equal(t, test.wantConverter, converter)
			assert.Equal(t, test.wantDoclingConfig, gotDoclingConfig)
		})
	}
}

func TestStorePassThrough(t *testing.T) {
	const (
		inputPath  = "pipelines/p/stages/crawl/"
		outputPath = "pipelines/p/stages/converted/"
		rawPath    = inputPath + "a.md"
	)
	rawMeta := &unstructured.RawFileMetadata{
		UID: "uid-a", FilePath: "docs/a.md", FileName: "a.md", FileURL: "https://example.com/a.md", SourceType: "s3",
	}
	unavailable := errors.New("store unavailable")
	tests := []struct {
		name        string
		retrieveErr error
		storeErr    error
		wantErr     string
	}{
		{name: "stores the raw text as the converted markdown"},
		{name: "reports a raw file it cannot read", retrieveErr: unavailable, wantErr: "reading " + rawPath + " to pass it through"},
		{name: "reports a converted file it cannot store", storeErr: unavailable, wantErr: "storing pass-through of " + rawPath},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			outputs := fakeOutputs{
				files:       map[string]string{rawPath: "# Title\n\nbody"},
				retrieveErr: test.retrieveErr,
				storeErr:    test.storeErr,
			}

			err := storePassThrough(context.Background(), outputs, rawPath, rawMeta, inputPath, outputPath)

			if test.wantErr != "" {
				assert.ErrorContains(t, err, test.wantErr)
				assert.ErrorIs(t, err, unavailable)
				assert.NotContains(t, outputs.files, outputPath+"a.md.json")
				return
			}
			require.NoError(t, err)
			var stored unstructured.ConvertedFile
			require.NoError(t, json.Unmarshal([]byte(outputs.files[outputPath+"a.md.json"]), &stored))
			require.NoError(t, stored.Validate())
			assert.Equal(t, "# Title\n\nbody", stored.ConvertedDocument.Content.Markdown)
			assert.Equal(t, &unstructured.ConvertedFileMetadata{
				RawFilePath: rawPath, FileIdentifier: "uid-a", FilePath: "docs/a.md", FileName: "a.md",
				FileURL: "https://example.com/a.md", SourceType: "s3",
				DocumentConverter: unstructured.DocumentConverterPassthrough,
			}, stored.ConvertedDocument.Metadata)
			// What needsConversion expects for this file, so the next pass skips it.
			converter, doclingConfig := expectedConversion(
				&operatorv1alpha1.DocumentProcessorConfig{PassThroughFormats: []string{"md"}}, rawPath)
			assert.True(t, stored.ConvertedDocument.Metadata.Equal(&unstructured.ConvertedFileMetadata{
				RawFilePath: rawPath, FileIdentifier: "uid-a", DocumentConverter: converter, DoclingConfig: doclingConfig,
			}))
		})
	}
}

func TestStatusGuardCountsProcessedInBatches(t *testing.T) {
	documentProcessorCR := &operatorv1alpha1.DocumentProcessor{}
	recorder := &jobsStatusRecorder{}
	status := &statusGuard{client: jobsStatusClient{writer: recorder}, documentProcessorCR: documentProcessorCR}

	for range 2*filesProcessedBatch + 5 {
		require.NoError(t, status.countProcessed(context.Background()))
	}
	assert.Equal(t, []int64{filesProcessedBatch, 2 * filesProcessedBatch}, recorder.filesProcessed)

	require.NoError(t, status.flushProcessed(context.Background()))
	require.NoError(t, status.flushProcessed(context.Background()), "a flush with nothing pending must not patch")
	assert.Equal(t, []int64{filesProcessedBatch, 2 * filesProcessedBatch, 2*filesProcessedBatch + 5}, recorder.filesProcessed)
	assert.Equal(t, int64(2*filesProcessedBatch+5), documentProcessorCR.Status.FilesProcessed)
}

func TestStatusGuardFlushReturnsAFailedPatchWithoutCountingTwice(t *testing.T) {
	patchFailed := errors.New("patch failed")
	documentProcessorCR := &operatorv1alpha1.DocumentProcessor{}
	recorder := &jobsStatusRecorder{err: patchFailed}
	status := &statusGuard{client: jobsStatusClient{writer: recorder}, documentProcessorCR: documentProcessorCR}
	require.NoError(t, status.countProcessed(context.Background()))

	assert.ErrorIs(t, status.flushProcessed(context.Background()), patchFailed)

	recorder.err = nil
	require.NoError(t, status.countProcessed(context.Background()))
	require.NoError(t, status.flushProcessed(context.Background()))
	// The failed patch's file is still in memory and goes out with the next one, once.
	assert.Equal(t, []int64{2}, recorder.filesProcessed)
	assert.Equal(t, int64(2), documentProcessorCR.Status.FilesProcessed)
}
