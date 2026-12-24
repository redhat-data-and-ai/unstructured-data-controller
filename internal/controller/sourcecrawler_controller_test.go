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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1alpha1 "github.com/redhat-data-and-ai/unstructured-data-controller/api/v1alpha1"
	"github.com/redhat-data-and-ai/unstructured-data-controller/internal/controller/controllerutils"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/unstructured"
)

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
	mu        sync.Mutex
	err       error
	persisted []int64
}

func (s *statusPatchRecorder) Patch(
	_ context.Context, obj client.Object, _ client.Patch, _ ...client.SubResourcePatchOption,
) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	// A merge patch carries the absolute value, so this is what the server stores.
	s.persisted = append(s.persisted, obj.(*operatorv1alpha1.SourceCrawler).Status.FilesProcessed)
	return nil
}

func (s *statusPatchRecorder) setErr(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err = err
}

func (s *statusPatchRecorder) recorded() []int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]int64(nil), s.persisted...)
}

// newTestUpdater returns an updater that adds every 10 files to a SourceCrawler
// whose status starts at filesProcessed 0, and the recorder behind its patches.
func newTestUpdater(t *testing.T) (unstructured.ProgressFunc, func() int64, *statusPatchRecorder, *operatorv1alpha1.SourceCrawler) {
	t.Helper()
	statusWriter := &statusPatchRecorder{}
	sourceCrawlerCR := &operatorv1alpha1.SourceCrawler{}
	reconciler := &SourceCrawlerReconciler{Client: statusPatchClient{writer: statusWriter}}
	update, notAdded := reconciler.filesProcessedUpdater(t.Context(), sourceCrawlerCR, 10)
	return update, notAdded, statusWriter, sourceCrawlerCR
}

func TestFilesProcessedUpdaterBelowOneBatchNeverPatches(t *testing.T) {
	update, notAdded, statusWriter, _ := newTestUpdater(t)

	update(4)
	update(5)

	assert.Empty(t, statusWriter.recorded(), "a crawl smaller than one batch leaves everything to the final patch")
	assert.Equal(t, int64(9), notAdded())
}

func TestFilesProcessedUpdaterPatchesEachBatchAndLeavesTheTail(t *testing.T) {
	update, notAdded, statusWriter, sourceCrawlerCR := newTestUpdater(t)

	for range 25 {
		update(1)
	}

	assert.Equal(t, []int64{10, 20}, statusWriter.recorded())
	assert.Equal(t, int64(20), sourceCrawlerCR.Status.FilesProcessed)
	assert.Equal(t, int64(5), notAdded())
}

// Drive reports metadata writes with the file, so one call can cross a batch.
func TestFilesProcessedUpdaterAddsEverythingWhenOneCallCrossesABatch(t *testing.T) {
	update, notAdded, statusWriter, _ := newTestUpdater(t)

	update(8)
	update(5)
	update(6)

	assert.Equal(t, []int64{13}, statusWriter.recorded())
	assert.Equal(t, int64(6), notAdded())
}

func TestFilesProcessedUpdaterRetriesAFailedPatchAfterAnotherBatch(t *testing.T) {
	update, notAdded, statusWriter, sourceCrawlerCR := newTestUpdater(t)
	statusWriter.setErr(errors.New("api server unavailable"))

	for range 10 {
		update(1)
	}
	statusWriter.setErr(nil)
	for range 9 {
		update(1)
	}

	assert.Empty(t, statusWriter.recorded(), "a failed patch must not be retried on every stored file")
	assert.Equal(t, int64(0), sourceCrawlerCR.Status.FilesProcessed,
		"a failed patch must leave the in-memory counter as it was")
	assert.Equal(t, int64(19), notAdded())

	update(1)

	assert.Equal(t, []int64{20}, statusWriter.recorded())
	assert.Equal(t, int64(0), notAdded())
}

// StatusPatch keeps its change when the patch fails; without the rollback the
// final patch would persist 24 here.
func TestFilesProcessedUpdaterFailureIsNotCountedTwiceByTheFinalPatch(t *testing.T) {
	update, notAdded, statusWriter, sourceCrawlerCR := newTestUpdater(t)
	statusWriter.setErr(errors.New("api server unavailable"))

	update(12)

	require.Equal(t, int64(0), sourceCrawlerCR.Status.FilesProcessed)
	require.Equal(t, int64(12), notAdded())

	statusWriter.setErr(nil)
	err := controllerutils.StatusPatch(t.Context(), statusPatchClient{writer: statusWriter}, sourceCrawlerCR, func() {
		sourceCrawlerCR.Status.FilesProcessed += notAdded()
	})

	require.NoError(t, err)
	assert.Equal(t, []int64{12}, statusWriter.recorded())
}

func TestFilesProcessedUpdaterIgnoresZero(t *testing.T) {
	update, notAdded, statusWriter, _ := newTestUpdater(t)

	update(0)

	assert.Empty(t, statusWriter.recorded())
	assert.Equal(t, int64(0), notAdded())
}

func TestFilesProcessedUpdaterCountsConcurrentCalls(t *testing.T) {
	update, notAdded, statusWriter, _ := newTestUpdater(t)

	var workers sync.WaitGroup
	for range 8 {
		workers.Go(func() {
			for range 100 {
				update(1)
			}
		})
	}
	workers.Wait()

	persisted := statusWriter.recorded()
	require.Len(t, persisted, 80, "one patch per batch")
	assert.Equal(t, int64(800), persisted[len(persisted)-1])
	assert.Equal(t, int64(0), notAdded())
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

func TestFilesPerStatusUpdate(t *testing.T) {
	fiveHundred := int32(500)
	controllerConfig := func(files *int32) *operatorv1alpha1.ControllerConfig {
		config := &operatorv1alpha1.ControllerConfig{}
		config.Name = operatorv1alpha1.ControllerConfigName
		config.Namespace = "pipelines"
		config.Spec.SourceCrawlerFilesPerStatusUpdate = files
		return config
	}

	tests := []struct {
		name   string
		config *operatorv1alpha1.ControllerConfig
		want   int64
	}{
		{"an unset field gives the default", controllerConfig(nil), operatorv1alpha1.DefaultSourceCrawlerFilesPerStatusUpdate},
		{"a set field is used", controllerConfig(&fiveHundred), 500},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			reconciler := &SourceCrawlerReconciler{Client: controllerConfigGetter{config: test.config}}

			filesPerUpdate, err := reconciler.filesPerStatusUpdate(t.Context(), "pipelines")

			require.NoError(t, err)
			assert.Equal(t, test.want, filesPerUpdate)
		})
	}

	t.Run("a missing ControllerConfig is an error", func(t *testing.T) {
		reconciler := &SourceCrawlerReconciler{Client: controllerConfigGetter{}}

		_, err := reconciler.filesPerStatusUpdate(t.Context(), "pipelines")

		require.ErrorContains(t, err, "getting ControllerConfig for files per status update")
		assert.True(t, apierrors.IsNotFound(err))
	})
}

// A repo is skipped only when its last sync stored this commit and config
// cleanly; anything else has to be cloned again.
func TestGitRepoSynced(t *testing.T) {
	const commitSHA, configHash = "commit-2", "config-2"
	tests := []struct {
		name string
		prev operatorv1alpha1.GitRepoStatus
		want bool
	}{
		{
			name: "the same commit and config after a clean sync",
			prev: operatorv1alpha1.GitRepoStatus{CommitSHA: commitSHA, ConfigHash: configHash},
			want: true,
		},
		{
			name: "the same commit and config after a failed sync",
			prev: operatorv1alpha1.GitRepoStatus{
				CommitSHA: commitSHA, ConfigHash: configHash, Error: "sync partially failed: put refused",
			},
		},
		{
			name: "a new commit",
			prev: operatorv1alpha1.GitRepoStatus{CommitSHA: "commit-1", ConfigHash: configHash},
		},
		{
			name: "a changed config",
			prev: operatorv1alpha1.GitRepoStatus{CommitSHA: commitSHA, ConfigHash: "config-1"},
		},
		{
			name: "a repo never synced",
			prev: operatorv1alpha1.GitRepoStatus{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, gitRepoSynced(tt.prev, commitSHA, configHash))
		})
	}
}

// Each crawl resizes the shared pool, so a ControllerConfig change applies
// from the next crawl without a restart.
func TestFilePoolTakesTheConfiguredLimit(t *testing.T) {
	saved := concurrentSourceFilesCfg.Load()
	t.Cleanup(func() { concurrentSourceFilesCfg.Store(saved) })
	pool := unstructured.NewFilePool(1)
	reconciler := &SourceCrawlerReconciler{FilePool: pool}
	crawl := pool.Join()
	// acquireNext reports whether the crawl may sync one more file, waiting briefly for it.
	acquireNext := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		return crawl.Acquire(ctx)
	}

	concurrentSourceFilesCfg.Store(3)
	assert.Same(t, pool, reconciler.filePool())
	for range 3 {
		require.NoError(t, acquireNext())
	}
	require.ErrorIs(t, acquireNext(), context.DeadlineExceeded, "the configured limit of 3 is reached")

	concurrentSourceFilesCfg.Store(4)
	reconciler.filePool()
	require.NoError(t, acquireNext(), "the raised limit applies at once")

	concurrentSourceFilesCfg.Store(0)
	reconciler.filePool()
	for range defaultConcurrentSourceFiles - 4 {
		require.NoError(t, acquireNext(), "an unset value falls back to the default")
	}
	require.ErrorIs(t, acquireNext(), context.DeadlineExceeded, "the default limit is reached")
}

func TestFilePoolIsOptional(t *testing.T) {
	assert.Nil(t, (&SourceCrawlerReconciler{}).filePool())
}
