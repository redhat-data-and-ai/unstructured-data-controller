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
	"time"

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

// startTestCrawlProgress starts a crawlProgress that flushes on each send to
// the returned channel. A send returns once the previous tick is handled.
func startTestCrawlProgress(recorder *flushRecorder) (*crawlProgress, chan<- time.Time) {
	progress := newCrawlProgress(logr.Discard(), recorder.flush)
	ticks := make(chan time.Time)
	progress.start(ticks)
	return progress, ticks
}

func TestCrawlProgressWithoutATickNeverFlushes(t *testing.T) {
	recorder := &flushRecorder{}
	progress, _ := startTestCrawlProgress(recorder)

	progress.add(3)
	progress.add(2)

	assert.Equal(t, int64(5), progress.stop(), "a crawl shorter than the interval leaves everything to the final patch")
	assert.Empty(t, recorder.recorded())
}

func TestCrawlProgressFlushesPendingOnATickWithoutAnotherAdd(t *testing.T) {
	recorder := &flushRecorder{}
	progress, ticks := startTestCrawlProgress(recorder)

	progress.add(3)
	progress.add(2)
	ticks <- time.Time{}

	assert.Equal(t, int64(0), progress.stop())
	assert.Equal(t, []int64{5}, recorder.recorded())
}

func TestCrawlProgressEachTickFlushesOnlyWhatIsNew(t *testing.T) {
	recorder := &flushRecorder{}
	progress, ticks := startTestCrawlProgress(recorder)

	progress.add(1)
	ticks <- time.Time{}
	ticks <- time.Time{}
	progress.add(3)
	ticks <- time.Time{}

	assert.Equal(t, int64(0), progress.stop())
	assert.Equal(t, []int64{1, 3}, recorder.recorded(), "a tick with nothing new must not patch")
}

func TestCrawlProgressRetriesAFailedFlushOnTheNextTick(t *testing.T) {
	recorder := &flushRecorder{failures: 1}
	progress, ticks := startTestCrawlProgress(recorder)

	progress.add(2)
	ticks <- time.Time{}
	progress.add(1)
	ticks <- time.Time{}

	assert.Equal(t, int64(0), progress.stop())
	assert.Equal(t, []int64{3}, recorder.recorded())
}

func TestCrawlProgressLeavesAFailedFlushForTheFinalPatch(t *testing.T) {
	recorder := &flushRecorder{failures: 1}
	progress, ticks := startTestCrawlProgress(recorder)

	progress.add(2)
	ticks <- time.Time{}

	assert.Equal(t, int64(2), progress.stop())
	assert.Empty(t, recorder.recorded())
}

func TestCrawlProgressCountsConcurrentAdds(t *testing.T) {
	recorder := &flushRecorder{}
	progress, ticks := startTestCrawlProgress(recorder)

	var workers sync.WaitGroup
	for range 8 {
		workers.Go(func() {
			for range 100 {
				progress.add(1)
			}
		})
	}
	for range 20 {
		ticks <- time.Time{}
	}
	workers.Wait()
	unflushed := progress.stop()

	var flushed int64
	for _, count := range recorder.recorded() {
		flushed += count
	}
	assert.Equal(t, int64(800), flushed+unflushed)
}

func TestCrawlProgressDuring(t *testing.T) {
	t.Run("a run shorter than the interval returns everything", func(t *testing.T) {
		recorder := &flushRecorder{}
		progress := newCrawlProgress(logr.Discard(), recorder.flush)

		unflushed := progress.during(time.Hour, func() { progress.add(3) })

		assert.Equal(t, int64(3), unflushed)
		assert.Empty(t, recorder.recorded())
	})

	t.Run("a run longer than the interval flushes while it runs", func(t *testing.T) {
		recorder := &flushRecorder{}
		progress := newCrawlProgress(logr.Discard(), recorder.flush)

		unflushed := progress.during(time.Millisecond, func() {
			progress.add(2)
			require.Eventually(t, func() bool { return len(recorder.recorded()) == 1 },
				5*time.Second, time.Millisecond)
		})

		assert.Equal(t, int64(0), unflushed)
		assert.Equal(t, []int64{2}, recorder.recorded())
	})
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

func TestSourceCrawlerProgressInterval(t *testing.T) {
	thirty := int32(30)
	controllerConfig := func(seconds *int32) *operatorv1alpha1.ControllerConfig {
		config := &operatorv1alpha1.ControllerConfig{}
		config.Name = operatorv1alpha1.ControllerConfigName
		config.Namespace = "pipelines"
		config.Spec.SourceCrawlerProgressIntervalSeconds = seconds
		return config
	}

	tests := []struct {
		name   string
		config *operatorv1alpha1.ControllerConfig
		want   time.Duration
	}{
		{"an unset field gives the default", controllerConfig(nil), operatorv1alpha1.DefaultSourceCrawlerProgressInterval},
		{"a set field is used", controllerConfig(&thirty), 30 * time.Second},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			reconciler := &SourceCrawlerReconciler{Client: controllerConfigGetter{config: test.config}}

			interval, err := reconciler.progressInterval(t.Context(), "pipelines")

			require.NoError(t, err)
			assert.Equal(t, test.want, interval)
		})
	}

	t.Run("a missing ControllerConfig is an error", func(t *testing.T) {
		reconciler := &SourceCrawlerReconciler{Client: controllerConfigGetter{}}

		_, err := reconciler.progressInterval(t.Context(), "pipelines")

		require.ErrorContains(t, err, "getting ControllerConfig for the crawl progress interval")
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
	progress := newCrawlProgress(logr.Discard(), reconciler.filesProcessedFlush(t.Context(), sourceCrawlerCR))
	ticks := make(chan time.Time)
	progress.start(ticks)

	progress.add(2)
	ticks <- time.Time{}
	unflushed := progress.stop()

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
