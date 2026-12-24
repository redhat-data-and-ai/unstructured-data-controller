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
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1alpha1 "github.com/redhat-data-and-ai/unstructured-data-controller/api/v1alpha1"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/unstructured"
)

// chunksStatusClient serves Status() from its chunksStatusRecorder.
type chunksStatusClient struct {
	client.Client
	writer *chunksStatusRecorder
}

func (c chunksStatusClient) Status() client.SubResourceWriter { return c.writer }

// chunksStatusRecorder keeps what each successful status patch would persist.
type chunksStatusRecorder struct {
	client.SubResourceWriter
	mu             sync.Mutex
	err            error
	filesProcessed []int64
	jobs           [][]operatorv1alpha1.ChunkJob
}

func (s *chunksStatusRecorder) Patch(
	_ context.Context, obj client.Object, _ client.Patch, _ ...client.SubResourcePatchOption,
) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	// A merge patch carries absolute values, so this is what the server stores.
	status := obj.(*operatorv1alpha1.ChunksGenerator).Status
	s.filesProcessed = append(s.filesProcessed, status.FilesProcessed)
	s.jobs = append(s.jobs, append([]operatorv1alpha1.ChunkJob(nil), status.Jobs...))
	return nil
}

func newChunkStatusGuard(recorder *chunksStatusRecorder) *chunkStatusGuard {
	return &chunkStatusGuard{
		client:            chunksStatusClient{writer: recorder},
		chunksGeneratorCR: &operatorv1alpha1.ChunksGenerator{},
	}
}

func TestChunkFiles(t *testing.T) {
	chunkingFailed := errors.New("chunking failed")
	files := []string{"a.json", "b.json", "c.json"}
	tests := []struct {
		name        string
		skipped     map[string]bool
		errs        map[string]error
		wantSkipped []string
		wantErrors  []error
	}{
		{name: "chunks every file", wantSkipped: []string{}},
		{
			name:        "collects the files left for the next pass",
			skipped:     map[string]bool{"b.json": true},
			wantSkipped: []string{"b.json"},
		},
		{
			name:        "collects the errors and keeps going",
			errs:        map[string]error{"a.json": chunkingFailed},
			wantSkipped: []string{},
			wantErrors:  []error{chunkingFailed},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var chunked atomic.Int32

			gotSkipped, gotErrors := chunkFiles(files, 2, func(convertedFilePath string) (bool, error) {
				chunked.Add(1)
				return test.skipped[convertedFilePath], test.errs[convertedFilePath]
			})

			assert.Equal(t, int32(len(files)), chunked.Load())
			assert.ElementsMatch(t, test.wantSkipped, gotSkipped)
			assert.Equal(t, test.wantErrors, gotErrors)
		})
	}
}

func TestChunkFilesReturnsAPanicAsAnError(t *testing.T) {
	_, gotErrors := chunkFiles([]string{"a.json", "b.json"}, 2, func(convertedFilePath string) (bool, error) {
		if convertedFilePath == "b.json" {
			panic("boom")
		}
		return false, nil
	})

	require.Len(t, gotErrors, 1)
	assert.ErrorContains(t, gotErrors[0], "chunking b.json panicked: boom")
}

func TestChunkFilesRunsUpToWorkersAtOnce(t *testing.T) {
	const workers = 4
	files := make([]string, 3*workers)
	for i := range files {
		files[i] = fmt.Sprintf("%d.json", i)
	}
	var inFlight, maxInFlight, arrived atomic.Int32
	allArrived := make(chan struct{})
	var closeOnce sync.Once

	_, gotErrors := chunkFiles(files, workers, func(string) (bool, error) {
		current := inFlight.Add(1)
		defer inFlight.Add(-1)
		for {
			highest := maxInFlight.Load()
			if current <= highest || maxInFlight.CompareAndSwap(highest, current) {
				break
			}
		}
		// Held until a full set of workers is running, so a sequential loop times out.
		if arrived.Add(1) == workers {
			closeOnce.Do(func() { close(allArrived) })
		}
		select {
		case <-allArrived:
		case <-time.After(2 * time.Second):
		}
		return false, nil
	})

	assert.Empty(t, gotErrors)
	assert.Equal(t, int32(workers), maxInFlight.Load())
}

func TestChunkStatusGuardReads(t *testing.T) {
	status := newChunkStatusGuard(&chunksStatusRecorder{})
	status.chunksGeneratorCR.Status.Jobs = []operatorv1alpha1.ChunkJob{
		{FilePath: "running.json", TaskID: "task-1"},
		{FilePath: "awaiting.json"},
	}
	status.chunksGeneratorCR.Status.PermanentlyFailingFiles = []string{"failing.json"}

	assert.Equal(t, "task-1", status.runningTaskID("running.json"))
	assert.Empty(t, status.runningTaskID("awaiting.json"), "a failed attempt has no running task")
	assert.Empty(t, status.runningTaskID("unknown.json"))
	assert.True(t, status.permanentlyFailing("failing.json"))
	assert.False(t, status.permanentlyFailing("running.json"))
}

func TestChunkStatusGuardCountsProcessedInBatches(t *testing.T) {
	recorder := &chunksStatusRecorder{}
	status := newChunkStatusGuard(recorder)

	for range 2*chunksFilesPerStatusUpdate + 7 {
		require.NoError(t, status.countProcessed(context.Background()))
	}
	assert.Equal(t, []int64{chunksFilesPerStatusUpdate, 2 * chunksFilesPerStatusUpdate}, recorder.filesProcessed)

	require.NoError(t, status.flushProcessed(context.Background()))
	require.NoError(t, status.flushProcessed(context.Background()), "a flush with nothing pending must not patch")
	assert.Equal(t, []int64{chunksFilesPerStatusUpdate, 2 * chunksFilesPerStatusUpdate, 2*chunksFilesPerStatusUpdate + 7},
		recorder.filesProcessed)
}

func TestChunkStatusGuardFlushReturnsAFailedPatchWithoutCountingTwice(t *testing.T) {
	patchFailed := errors.New("patch failed")
	recorder := &chunksStatusRecorder{err: patchFailed}
	status := newChunkStatusGuard(recorder)
	require.NoError(t, status.countProcessed(context.Background()))

	assert.ErrorIs(t, status.flushProcessed(context.Background()), patchFailed)

	recorder.err = nil
	require.NoError(t, status.countProcessed(context.Background()))
	require.NoError(t, status.flushProcessed(context.Background()))
	// The failed patch's file is still in memory and goes out with the next one, once.
	assert.Equal(t, []int64{2}, recorder.filesProcessed)
	assert.Equal(t, int64(2), status.chunksGeneratorCR.Status.FilesProcessed)
}

func TestRecordChunkJob(t *testing.T) {
	convertedFile := func(fileIdentifier string) *unstructured.ConvertedFile {
		return &unstructured.ConvertedFile{ConvertedDocument: &unstructured.ConvertedDocument{
			Metadata: &unstructured.ConvertedFileMetadata{FileIdentifier: fileIdentifier},
		}}
	}

	t.Run("carries a failed attempt's count forward", func(t *testing.T) {
		recorder := &chunksStatusRecorder{}
		status := newChunkStatusGuard(recorder)
		status.chunksGeneratorCR.Status.Jobs = []operatorv1alpha1.ChunkJob{{FilePath: "a.json", Attempts: 2}}

		require.NoError(t, recordChunkJob(context.Background(), status, convertedFile("uid-a"), "a.json",
			operatorv1alpha1.ChunksGeneratorConfig{}, "task-a"))

		job := status.chunksGeneratorCR.GetJobByFilePath("a.json")
		require.NotNil(t, job)
		assert.Equal(t, 3, job.Attempts)
		assert.Equal(t, "task-a", job.TaskID)
		assert.Equal(t, "uid-a", job.FileIdentifier)
	})

	t.Run("keeps every job when many are recorded at once", func(t *testing.T) {
		recorder := &chunksStatusRecorder{}
		status := newChunkStatusGuard(recorder)
		const jobs = 50

		var wg sync.WaitGroup
		for i := range jobs {
			wg.Go(func() {
				assert.NoError(t, recordChunkJob(context.Background(), status, convertedFile("uid"),
					fmt.Sprintf("%d.json", i), operatorv1alpha1.ChunksGeneratorConfig{}, fmt.Sprintf("task-%d", i)))
			})
		}
		wg.Wait()

		assert.Len(t, status.chunksGeneratorCR.Status.Jobs, jobs)
		require.Len(t, recorder.jobs, jobs)
		assert.Len(t, recorder.jobs[jobs-1], jobs, "a concurrent patch overwrote another")
	})

	t.Run("returns the API error", func(t *testing.T) {
		patchFailed := errors.New("patch failed")
		status := newChunkStatusGuard(&chunksStatusRecorder{err: patchFailed})

		assert.ErrorIs(t, recordChunkJob(context.Background(), status, convertedFile("uid-a"), "a.json",
			operatorv1alpha1.ChunksGeneratorConfig{}, "task-a"), patchFailed)
	})
}
