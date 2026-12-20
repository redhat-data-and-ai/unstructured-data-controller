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
	"errors"
	"sync"
	"testing"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1alpha1 "github.com/redhat-data-and-ai/unstructured-data-controller/api/v1alpha1"
	"github.com/redhat-data-and-ai/unstructured-data-controller/internal/controller/controllerutils"
)

// flushRecorder records each flush, failing the first failures calls.
type flushRecorder struct {
	mu       sync.Mutex
	flushes  []int64
	failures int
}

func (f *flushRecorder) flush(count int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failures > 0 {
		f.failures--
		return errors.New("api server unavailable")
	}
	f.flushes = append(f.flushes, count)
	return nil
}

func (f *flushRecorder) recorded() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int64(nil), f.flushes...)
}

// newTestCrawlProgress returns a crawlProgress that flushes every 10 items.
func newTestCrawlProgress(recorder *flushRecorder) *crawlProgress {
	return newCrawlProgress(logr.Discard(), 10, recorder.flush)
}

func TestCrawlProgressBelowTheBatchSizeNeverFlushes(t *testing.T) {
	recorder := &flushRecorder{}
	progress := newTestCrawlProgress(recorder)

	progress.add(4)
	progress.add(5)

	assert.Empty(t, recorder.recorded(), "a crawl smaller than one batch leaves everything to the final patch")
	assert.Equal(t, int64(9), progress.unflushed())
}

func TestCrawlProgressFlushesWhenABatchIsReached(t *testing.T) {
	recorder := &flushRecorder{}
	progress := newTestCrawlProgress(recorder)

	for range 10 {
		progress.add(1)
	}

	assert.Equal(t, []int64{10}, recorder.recorded())
	assert.Equal(t, int64(0), progress.unflushed())
}

func TestCrawlProgressFlushesEachBatchAndLeavesTheTail(t *testing.T) {
	recorder := &flushRecorder{}
	progress := newTestCrawlProgress(recorder)

	for range 25 {
		progress.add(1)
	}

	assert.Equal(t, []int64{10, 10}, recorder.recorded())
	assert.Equal(t, int64(5), progress.unflushed())
}

// Drive reports metadata writes with the file, so one call can cross a batch.
func TestCrawlProgressFlushesEverythingPendingWhenOneAddCrossesABatch(t *testing.T) {
	recorder := &flushRecorder{}
	progress := newTestCrawlProgress(recorder)

	progress.add(8)
	progress.add(5)
	progress.add(6)

	assert.Equal(t, []int64{13}, recorder.recorded())
	assert.Equal(t, int64(6), progress.unflushed())
}

func TestCrawlProgressRetriesAFailedFlushAfterAnotherBatch(t *testing.T) {
	recorder := &flushRecorder{failures: 1}
	progress := newTestCrawlProgress(recorder)

	for range 10 {
		progress.add(1)
	}
	for range 9 {
		progress.add(1)
	}

	assert.Empty(t, recorder.recorded(), "a failed flush must not be retried on every stored file")
	assert.Equal(t, int64(19), progress.unflushed())

	progress.add(1)

	assert.Equal(t, []int64{20}, recorder.recorded())
	assert.Equal(t, int64(0), progress.unflushed())
}

func TestCrawlProgressLeavesAFailedFlushForTheFinalPatch(t *testing.T) {
	recorder := &flushRecorder{failures: 1}
	progress := newTestCrawlProgress(recorder)

	progress.add(12)

	assert.Empty(t, recorder.recorded())
	assert.Equal(t, int64(12), progress.unflushed())
}

func TestCrawlProgressDoesNotFlushForZero(t *testing.T) {
	recorder := &flushRecorder{}
	progress := newTestCrawlProgress(recorder)

	progress.add(0)

	assert.Empty(t, recorder.recorded())
}

func TestCrawlProgressCountsConcurrentAdds(t *testing.T) {
	recorder := &flushRecorder{}
	progress := newTestCrawlProgress(recorder)

	var workers sync.WaitGroup
	for range 8 {
		workers.Go(func() {
			for range 100 {
				progress.add(1)
			}
		})
	}
	workers.Wait()

	var flushed int64
	for _, count := range recorder.recorded() {
		flushed += count
	}
	assert.Equal(t, int64(800), flushed+progress.unflushed())
	assert.Len(t, recorder.recorded(), 80, "one flush per batch")
}

// controllerConfigGetter answers Get for a ControllerConfig and nothing else.
type controllerConfigGetter struct {
	client.Client
	config *operatorv1alpha1.ControllerConfig
}

func (g controllerConfigGetter) Get(_ context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	target, ok := obj.(*operatorv1alpha1.ControllerConfig)
	if !ok || g.config == nil || key.Name != g.config.Name || key.Namespace != g.config.Namespace {
		return apierrors.NewNotFound(schema.GroupResource{Resource: "controllerconfigs"}, key.Name)
	}
	g.config.DeepCopyInto(target)
	return nil
}

func TestSourceCrawlerProgressBatchSize(t *testing.T) {
	fiveHundred := int32(500)
	controllerConfig := func(files *int32) *operatorv1alpha1.ControllerConfig {
		config := &operatorv1alpha1.ControllerConfig{}
		config.Name = operatorv1alpha1.ControllerConfigName
		config.Namespace = "pipelines"
		config.Spec.SourceCrawlerProgressEveryNFiles = files
		return config
	}

	tests := []struct {
		name   string
		config *operatorv1alpha1.ControllerConfig
		want   int64
	}{
		{"an unset field gives the default", controllerConfig(nil), operatorv1alpha1.DefaultSourceCrawlerProgressEveryNFiles},
		{"a set field is used", controllerConfig(&fiveHundred), 500},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			reconciler := &SourceCrawlerReconciler{Client: controllerConfigGetter{config: test.config}}

			batchSize, err := reconciler.progressBatchSize(t.Context(), "pipelines")

			require.NoError(t, err)
			assert.Equal(t, test.want, batchSize)
		})
	}

	t.Run("a missing ControllerConfig is an error", func(t *testing.T) {
		reconciler := &SourceCrawlerReconciler{Client: controllerConfigGetter{}}

		_, err := reconciler.progressBatchSize(t.Context(), "pipelines")

		require.ErrorContains(t, err, "getting ControllerConfig for the crawl progress batch size")
		assert.True(t, apierrors.IsNotFound(err))
	})
}

// statusPatchClient serves Status() from its statusPatchRecorder.
type statusPatchClient struct {
	client.Client
	writer *statusPatchRecorder
}

func (c statusPatchClient) Status() client.SubResourceWriter { return c.writer }

// statusPatchRecorder records the filesProcessed each status patch would
// persist, and fails patches while err is set.
type statusPatchRecorder struct {
	client.SubResourceWriter
	err       error
	persisted []int64
}

func (s *statusPatchRecorder) Patch(
	_ context.Context, obj client.Object, _ client.Patch, _ ...client.SubResourcePatchOption,
) error {
	if s.err != nil {
		return s.err
	}
	// A merge patch carries the absolute value, so this is what the server stores.
	s.persisted = append(s.persisted, obj.(*operatorv1alpha1.SourceCrawler).Status.FilesProcessed)
	return nil
}

func TestFilesProcessedFlushAddsTheCountWhenThePatchSucceeds(t *testing.T) {
	statusWriter := &statusPatchRecorder{}
	sourceCrawlerCR := &operatorv1alpha1.SourceCrawler{}
	sourceCrawlerCR.Status.FilesProcessed = 10
	reconciler := &SourceCrawlerReconciler{Client: statusPatchClient{writer: statusWriter}}

	err := reconciler.filesProcessedFlush(t.Context(), sourceCrawlerCR)(3)

	require.NoError(t, err)
	assert.Equal(t, []int64{13}, statusWriter.persisted)
	assert.Equal(t, int64(13), sourceCrawlerCR.Status.FilesProcessed)
}

func TestFilesProcessedFlushFailureIsNotCountedTwiceByTheFinalPatch(t *testing.T) {
	statusWriter := &statusPatchRecorder{err: errors.New("api server unavailable")}
	sourceCrawlerCR := &operatorv1alpha1.SourceCrawler{}
	sourceCrawlerCR.Status.FilesProcessed = 10
	reconciler := &SourceCrawlerReconciler{Client: statusPatchClient{writer: statusWriter}}
	progress := newCrawlProgress(logr.Discard(), 2, reconciler.filesProcessedFlush(t.Context(), sourceCrawlerCR))

	progress.add(2)
	unflushed := progress.unflushed()

	require.Equal(t, int64(10), sourceCrawlerCR.Status.FilesProcessed,
		"a failed flush must leave the in-memory counter as it was")
	require.Equal(t, int64(2), unflushed)

	statusWriter.err = nil
	err := controllerutils.StatusPatch(t.Context(), reconciler.Client, sourceCrawlerCR, func() {
		sourceCrawlerCR.Status.FilesProcessed += unflushed
	})

	require.NoError(t, err)
	assert.Equal(t, []int64{12}, statusWriter.persisted)
}
