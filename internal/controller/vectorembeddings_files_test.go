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
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	operatorv1alpha1 "github.com/redhat-data-and-ai/unstructured-data-controller/api/v1alpha1"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/embedding"
)

// probeTimeout bounds every wait in these tests, so a broken pool fails the
// test instead of hanging it.
const probeTimeout = 5 * time.Second

func TestEmbedFiles(t *testing.T) {
	outage := &embedding.APIError{StatusCode: http.StatusServiceUnavailable}
	unreachable := fmt.Errorf("%w: dial tcp: connection refused", embedding.ErrUnreachable)
	timedOut := fmt.Errorf("embedding request timed out: %w", context.DeadlineExceeded)
	corrupt := errors.New("decoding chunks file")
	files := []string{"a", "b", "c"}

	tests := []struct {
		name        string
		results     map[string]error
		wantVisited []string
		wantErrors  []error
	}{
		{name: "all succeed", wantVisited: files},
		{name: "an outage stops the loop at the first file", results: map[string]error{"a": outage},
			wantVisited: []string{"a"}, wantErrors: []error{outage}},
		{name: "an outage mid-way keeps what already ran", results: map[string]error{"b": outage},
			wantVisited: []string{"a", "b"}, wantErrors: []error{outage}},
		{name: "a corrupt file does not stop the files after it", results: map[string]error{"a": corrupt},
			wantVisited: files, wantErrors: []error{corrupt}},
		{name: "an unreachable API stops the loop at the first file", results: map[string]error{"a": unreachable},
			wantVisited: []string{"a"}, wantErrors: []error{embedding.ErrUnreachable}},
		{name: "one file timing out does not stop the files after it", results: map[string]error{"a": timedOut},
			wantVisited: files, wantErrors: []error{context.DeadlineExceeded}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var mu sync.Mutex
			var visited []string
			// One worker, so the order files are handed out in is the order they run.
			errs := embedFiles(t.Context(), files, 1, func(path string) error {
				mu.Lock()
				visited = append(visited, path)
				mu.Unlock()
				return test.results[path]
			})

			assert.Equal(t, test.wantVisited, visited)
			require.Len(t, errs, len(test.wantErrors))
			for i, want := range test.wantErrors {
				assert.ErrorIs(t, errs[i], want)
			}
		})
	}
}

// concurrencyProbe records how many callers are inside it at once. Each caller
// waits until want callers are inside together, which proves they run in
// parallel, then stays a little longer so a caller beyond the limit would
// show up in peak.
type concurrencyProbe struct {
	want     int
	together chan struct{}
	once     sync.Once

	mu           sync.Mutex
	inside, most int
}

func newConcurrencyProbe(want int) *concurrencyProbe {
	return &concurrencyProbe{want: want, together: make(chan struct{})}
}

func (p *concurrencyProbe) enter() error {
	p.mu.Lock()
	p.inside++
	p.most = max(p.most, p.inside)
	if p.inside == p.want {
		p.once.Do(func() { time.AfterFunc(50*time.Millisecond, func() { close(p.together) }) })
	}
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		p.inside--
		p.mu.Unlock()
	}()

	select {
	case <-p.together:
		return nil
	case <-time.After(probeTimeout):
		return fmt.Errorf("callers never reached %d in parallel", p.want)
	}
}

func (p *concurrencyProbe) peak() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.most
}

func TestEmbedFilesRunsFilesInParallelUpToTheLimit(t *testing.T) {
	tests := []struct {
		name         string
		workers      int64
		files        int
		wantParallel int
	}{
		{name: "one worker runs one file at a time", workers: 1, files: 6, wantParallel: 1},
		{name: "four workers run four files at a time", workers: 4, files: 12, wantParallel: 4},
		{name: "more workers than files run every file at once", workers: 8, files: 3, wantParallel: 3},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			files := make([]string, test.files)
			for i := range files {
				files[i] = fmt.Sprintf("file-%d", i)
			}
			probe := newConcurrencyProbe(test.wantParallel)

			errs := embedFiles(t.Context(), files, test.workers, func(string) error { return probe.enter() })

			assert.Empty(t, errs)
			assert.Equal(t, test.wantParallel, probe.peak())
		})
	}
}

// A file already handed out has its own result to record, so an outage stops
// the hand-out but not the files in flight.
func TestEmbedFilesFinishesFilesInFlightAfterAnOutage(t *testing.T) {
	stopped := make(chan struct{})
	var stoppedOnce sync.Once
	ctx := log.IntoContext(t.Context(), funcr.New(func(_, args string) {
		if strings.Contains(args, "embedding API is unavailable") {
			stoppedOnce.Do(func() { close(stopped) })
		}
	}, funcr.Options{}))

	outage := &embedding.APIError{StatusCode: http.StatusTooManyRequests}
	secondStarted := make(chan struct{})
	var mu sync.Mutex
	var visited, finished []string

	errs := embedFiles(ctx, []string{"a", "b", "c", "d"}, 2, func(path string) error {
		mu.Lock()
		visited = append(visited, path)
		mu.Unlock()
		switch path {
		case "a":
			select {
			case <-secondStarted:
			case <-time.After(probeTimeout):
				return errors.New("the second file was never handed out")
			}
			return outage
		case "b":
			close(secondStarted)
			// Held until the hand-out has stopped, so b is still running when it does.
			select {
			case <-stopped:
			case <-time.After(probeTimeout):
				return errors.New("the hand-out never stopped")
			}
		default:
			return fmt.Errorf("%s was handed out after the outage", path)
		}
		mu.Lock()
		finished = append(finished, path)
		mu.Unlock()
		return nil
	})

	assert.ElementsMatch(t, []string{"a", "b"}, visited)
	assert.Equal(t, []string{"b"}, finished)
	require.Len(t, errs, 1)
	assert.ErrorIs(t, errs[0], outage)
}

func TestEmbedFilesReturnsAPanicAsAnError(t *testing.T) {
	var mu sync.Mutex
	var finished []string

	errs := embedFiles(t.Context(), []string{"a", "b", "c"}, 2, func(path string) error {
		if path == "b" {
			panic("index out of range")
		}
		mu.Lock()
		finished = append(finished, path)
		mu.Unlock()
		return nil
	})

	require.Len(t, errs, 1)
	assert.Contains(t, errs[0].Error(), "panic while embedding b: index out of range")
	assert.ElementsMatch(t, []string{"a", "c"}, finished, "a panic does not stop the other files")
}

// probingEmbeddingGenerator counts its calls and passes each through probe.
type probingEmbeddingGenerator struct {
	probe *concurrencyProbe
	err   error

	mu    sync.Mutex
	calls int
}

func (g *probingEmbeddingGenerator) GenerateEmbeddings(
	_ context.Context, inputs []string, _ string,
) (*embedding.EmbeddingResult, error) {
	g.mu.Lock()
	g.calls++
	g.mu.Unlock()
	if g.probe != nil {
		if err := g.probe.enter(); err != nil {
			return nil, err
		}
	}
	if g.err != nil {
		return nil, g.err
	}
	return &embedding.EmbeddingResult{Embeddings: make([][]float64, len(inputs)), Count: len(inputs)}, nil
}

func (g *probingEmbeddingGenerator) callCount() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.calls
}

func TestLimitedEmbeddingGeneratorCapsConcurrentRequests(t *testing.T) {
	tests := []struct {
		name string
		size int64
	}{
		{name: "a limit of one sends one request at a time", size: 1},
		{name: "a limit of three sends three requests at a time", size: 3},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			probe := newConcurrencyProbe(int(test.size))
			limited := limitedEmbeddingGenerator{
				next:  &probingEmbeddingGenerator{probe: probe},
				slots: newEmbeddingRequestLimiter(test.size).slots,
			}

			var callers sync.WaitGroup
			errs := make([]error, 8)
			for i := range errs {
				callers.Go(func() {
					_, errs[i] = limited.GenerateEmbeddings(t.Context(), []string{"text"}, "float")
				})
			}
			callers.Wait()

			for _, err := range errs {
				assert.NoError(t, err)
			}
			assert.Equal(t, int(test.size), probe.peak())
		})
	}
}

func TestLimitedEmbeddingGeneratorFreesTheSlotWhenARequestFails(t *testing.T) {
	refused := &embedding.APIError{StatusCode: http.StatusBadGateway}
	slots := semaphore.NewWeighted(1)
	failing := limitedEmbeddingGenerator{next: &probingEmbeddingGenerator{err: refused}, slots: slots}

	_, err := failing.GenerateEmbeddings(t.Context(), []string{"text"}, "float")
	require.ErrorIs(t, err, refused)

	assert.True(t, slots.TryAcquire(1), "a failed request must give its slot back")
}

func TestLimitedEmbeddingGeneratorGivesUpWaitingWhenTheContextEnds(t *testing.T) {
	slots := semaphore.NewWeighted(1)
	require.True(t, slots.TryAcquire(1))
	generator := &probingEmbeddingGenerator{}
	limited := limitedEmbeddingGenerator{next: generator, slots: slots}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()

	_, err := limited.GenerateEmbeddings(ctx, []string{"text"}, "float")

	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Contains(t, err.Error(), "waiting for an embedding request slot")
	assert.Zero(t, generator.callCount(), "no request is sent without a slot")
}

// vegStatusClient serves Status() from its vegStatusRecorder.
type vegStatusClient struct {
	client.Client
	writer *vegStatusRecorder
}

func (c vegStatusClient) Status() client.SubResourceWriter { return c.writer }

// vegStatusRecorder records the filesProcessed each status patch would persist,
// and fails patches while err is set.
type vegStatusRecorder struct {
	client.SubResourceWriter
	mu        sync.Mutex
	err       error
	persisted []int64
}

func (s *vegStatusRecorder) Patch(
	_ context.Context, obj client.Object, _ client.Patch, _ ...client.SubResourcePatchOption,
) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	// A merge patch carries the absolute value, so this is what the server stores.
	s.persisted = append(s.persisted, obj.(*operatorv1alpha1.VectorEmbeddingsGenerator).Status.FilesProcessed)
	return nil
}

func (s *vegStatusRecorder) setErr(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err = err
}

func (s *vegStatusRecorder) recorded() []int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]int64(nil), s.persisted...)
}

// newTestReporter returns a reporter that patches every 10 files.
func newTestReporter() (*filesProcessedReporter, *vegStatusRecorder) {
	statusWriter := &vegStatusRecorder{}
	return &filesProcessedReporter{
		client:                      vegStatusClient{writer: statusWriter},
		vectorEmbeddingsGeneratorCR: &operatorv1alpha1.VectorEmbeddingsGenerator{},
		filesPerUpdate:              10,
	}, statusWriter
}

func TestEmbedAndReport(t *testing.T) {
	failed := errors.New("embedding failed")

	tests := []struct {
		name          string
		files         int
		uncounted     map[int]error // files that count nothing, with their error
		failedCounted map[int]bool  // files that fail but count, like a stored failure record
		wantPersisted []int64
		wantErrors    int
	}{
		{name: "a pass smaller than one batch is added by the final flush", files: 5, wantPersisted: []int64{5}},
		{name: "each full batch is patched during the pass", files: 25, wantPersisted: []int64{10, 20, 25}},
		{name: "a pass of exact batches needs no final patch", files: 20, wantPersisted: []int64{10, 20}},
		{name: "files counted before failures are flushed before the error return", files: 15,
			uncounted: map[int]error{3: failed, 7: failed}, wantPersisted: []int64{10, 13}, wantErrors: 2},
		{name: "a stored failure record counts", files: 3, failedCounted: map[int]bool{1: true},
			wantPersisted: []int64{3}, wantErrors: 1},
		{name: "a skipped file counts nothing", files: 3, uncounted: map[int]error{0: nil, 1: nil, 2: nil}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			files := make([]string, test.files)
			index := make(map[string]int, test.files)
			for i := range files {
				files[i] = fmt.Sprintf("file-%d", i)
				index[files[i]] = i
			}
			reporter, statusWriter := newTestReporter()

			errs, flushErr := embedAndReport(t.Context(), files, 4, reporter, func(path string) (bool, error) {
				i := index[path]
				if err, ok := test.uncounted[i]; ok {
					return false, err
				}
				if test.failedCounted[i] {
					return true, failed
				}
				return true, nil
			})

			require.NoError(t, flushErr)
			assert.Len(t, errs, test.wantErrors)
			for _, err := range errs {
				assert.ErrorIs(t, err, failed)
			}
			assert.Equal(t, test.wantPersisted, statusWriter.recorded())
		})
	}
}

func TestEmbedAndReportReturnsAFailedFlush(t *testing.T) {
	reporter, statusWriter := newTestReporter()
	unavailable := errors.New("API server unavailable")
	statusWriter.setErr(unavailable)

	errs, flushErr := embedAndReport(t.Context(), []string{"a", "b"}, 2, reporter, func(string) (bool, error) {
		return true, nil
	})

	assert.Empty(t, errs)
	require.ErrorIs(t, flushErr, unavailable)
	assert.Contains(t, flushErr.Error(), "adding 2 files to filesProcessed")
	assert.Zero(t, reporter.vectorEmbeddingsGeneratorCR.Status.FilesProcessed,
		"a failed patch must leave the in-memory count as the server has it")
}

// A batch whose patch fails stays unreported, so the next patch adds it once.
func TestFilesProcessedReporterRetriesAFailedBatchWithoutCountingItTwice(t *testing.T) {
	reporter, statusWriter := newTestReporter()
	statusWriter.setErr(errors.New("API server unavailable"))
	for range 10 {
		reporter.add(t.Context())
	}
	statusWriter.setErr(nil)
	for range 5 {
		reporter.add(t.Context())
	}

	require.NoError(t, reporter.flush(t.Context()))

	assert.Equal(t, []int64{15}, statusWriter.recorded())
	assert.Equal(t, int64(15), reporter.vectorEmbeddingsGeneratorCR.Status.FilesProcessed)
}

func TestFilesProcessedReporterFlushWithNothingReportedDoesNotPatch(t *testing.T) {
	reporter, statusWriter := newTestReporter()

	require.NoError(t, reporter.flush(t.Context()))

	assert.Empty(t, statusWriter.recorded())
}

// Run with -race: unserialised StatusPatch calls on one object race and lose counts.
func TestFilesProcessedReporterCountsConcurrentAdds(t *testing.T) {
	reporter, statusWriter := newTestReporter()

	var workers sync.WaitGroup
	for range 8 {
		workers.Go(func() {
			for range 100 {
				reporter.add(t.Context())
			}
		})
	}
	workers.Wait()
	require.NoError(t, reporter.flush(t.Context()))

	persisted := statusWriter.recorded()
	require.NotEmpty(t, persisted)
	assert.IsIncreasing(t, persisted)
	assert.Equal(t, int64(800), persisted[len(persisted)-1])
}
