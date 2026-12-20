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

// manualClock only moves when a test advances it.
type manualClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *manualClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *manualClock) advance(step time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(step)
}

// flushRecorder records each flush and fails while err is set.
type flushRecorder struct {
	mu      sync.Mutex
	flushes []int64
	err     error
}

func (f *flushRecorder) flush(count int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	f.flushes = append(f.flushes, count)
	return nil
}

func (f *flushRecorder) recorded() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int64(nil), f.flushes...)
}

func newTestCrawlProgress(interval time.Duration) (*crawlProgress, *manualClock, *flushRecorder) {
	clock := &manualClock{now: time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)}
	recorder := &flushRecorder{}
	return newCrawlProgress(logr.Discard(), interval, clock.Now, recorder.flush), clock, recorder
}

func TestCrawlProgressShorterThanTheIntervalNeverFlushes(t *testing.T) {
	progress, clock, recorder := newTestCrawlProgress(time.Minute)

	progress.add(3)
	clock.advance(59 * time.Second)
	progress.add(2)

	assert.Empty(t, recorder.recorded(), "a crawl shorter than the interval must leave the patch to the end")
	assert.Equal(t, int64(5), progress.unflushed())
}

func TestCrawlProgressFlushesEverythingPendingOnceTheIntervalPasses(t *testing.T) {
	progress, clock, recorder := newTestCrawlProgress(time.Minute)

	progress.add(3)
	clock.advance(time.Minute)
	progress.add(2)

	assert.Equal(t, []int64{5}, recorder.recorded())
	assert.Equal(t, int64(0), progress.unflushed())
}

func TestCrawlProgressFlushesAtMostOncePerInterval(t *testing.T) {
	progress, clock, recorder := newTestCrawlProgress(time.Minute)

	clock.advance(time.Minute)
	progress.add(1)
	progress.add(1)
	clock.advance(30 * time.Second)
	progress.add(1)
	clock.advance(30 * time.Second)
	progress.add(1)

	assert.Equal(t, []int64{1, 3}, recorder.recorded())
	assert.Equal(t, int64(0), progress.unflushed())
}

func TestCrawlProgressLeavesTheTailForTheFinalPatch(t *testing.T) {
	progress, clock, recorder := newTestCrawlProgress(time.Minute)

	clock.advance(time.Minute)
	progress.add(4)
	progress.add(6)

	assert.Equal(t, []int64{4}, recorder.recorded())
	assert.Equal(t, int64(6), progress.unflushed())
}

func TestCrawlProgressKeepsAFailedFlushPendingAndRetriesAfterTheInterval(t *testing.T) {
	progress, clock, recorder := newTestCrawlProgress(time.Minute)
	recorder.err = errors.New("api server unavailable")

	clock.advance(time.Minute)
	progress.add(2)
	recorder.err = nil
	progress.add(1)

	assert.Empty(t, recorder.recorded(), "a failed flush must not be retried before the interval passes")
	assert.Equal(t, int64(3), progress.unflushed())

	clock.advance(time.Minute)
	progress.add(1)

	assert.Equal(t, []int64{4}, recorder.recorded())
	assert.Equal(t, int64(0), progress.unflushed())
}

func TestCrawlProgressDoesNotFlushWithNothingPending(t *testing.T) {
	progress, clock, recorder := newTestCrawlProgress(time.Minute)

	clock.advance(time.Minute)
	progress.add(0)

	assert.Empty(t, recorder.recorded())
}

func TestCrawlProgressCountsConcurrentAdds(t *testing.T) {
	progress, clock, recorder := newTestCrawlProgress(time.Millisecond)

	var workers sync.WaitGroup
	for range 8 {
		workers.Go(func() {
			for range 100 {
				clock.advance(time.Millisecond)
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
	clock := &manualClock{now: time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)}
	progress := newCrawlProgress(logr.Discard(), time.Minute, clock.Now,
		reconciler.filesProcessedFlush(t.Context(), sourceCrawlerCR))

	clock.advance(time.Minute)
	progress.add(2)

	require.Equal(t, int64(10), sourceCrawlerCR.Status.FilesProcessed,
		"a failed flush must leave the in-memory counter as it was")
	require.Equal(t, int64(2), progress.unflushed())

	statusWriter.err = nil
	err := controllerutils.StatusPatch(t.Context(), reconciler.Client, sourceCrawlerCR, func() {
		sourceCrawlerCR.Status.FilesProcessed += progress.unflushed()
	})

	require.NoError(t, err)
	assert.Equal(t, []int64{12}, statusWriter.persisted)
}
