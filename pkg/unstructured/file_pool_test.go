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

package unstructured

import (
	"context"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// poolState returns how many files are in flight and how many crawls wait.
func poolState(pool *FilePool) (held, waiting int) {
	pool.mu.Lock()
	defer pool.mu.Unlock()
	return pool.inUse, len(pool.queue)
}

// crawlState returns how many files a crawl has in flight and whether it waits.
func crawlState(crawl *CrawlSlots) (inFlight int, queued bool) {
	crawl.pool.mu.Lock()
	defer crawl.pool.mu.Unlock()
	return crawl.inFlight, crawl.ready != nil
}

// waitForWaiters returns once n crawls are waiting on pool.
func waitForWaiters(t *testing.T, pool *FilePool, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, waiting := poolState(pool); waiting == n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("never saw %d crawls waiting", n)
		}
		runtime.Gosched()
	}
}

// acquireAsync starts an Acquire expected to wait and returns once waiting
// crawls are queued; name is sent on granted when the file is granted.
func acquireAsync(t *testing.T, crawl *CrawlSlots, name string, granted chan<- string, waiting int) {
	t.Helper()
	go func() {
		if err := crawl.Acquire(context.Background()); err != nil {
			t.Errorf("acquire %s: %v", name, err)
			return
		}
		granted <- name
	}()
	waitForWaiters(t, crawl.pool, waiting)
}

func receive(t *testing.T, granted <-chan string) string {
	t.Helper()
	select {
	case name := <-granted:
		return name
	case <-time.After(5 * time.Second):
		t.Fatal("no file was granted")
		return ""
	}
}

// acquireNow acquires n files that must be granted without waiting.
func acquireNow(t *testing.T, crawl *CrawlSlots, n int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for range n {
		require.NoError(t, crawl.Acquire(ctx))
	}
}

// joinHolding joins n crawls to pool, each holding one file.
func joinHolding(t *testing.T, pool *FilePool, n int) []*CrawlSlots {
	t.Helper()
	crawls := make([]*CrawlSlots, n)
	for i := range crawls {
		crawls[i] = pool.Join()
		acquireNow(t, crawls[i], 1)
	}
	return crawls
}

func TestFilePoolGrantsOneCrawlExactlyTheLimit(t *testing.T) {
	pool := NewFilePool(3)
	crawl := pool.Join()
	acquireNow(t, crawl, 3)
	granted := make(chan string, 1)

	acquireAsync(t, crawl, "fourth", granted, 1)

	held, waiting := poolState(pool)
	assert.Equal(t, 3, held)
	assert.Equal(t, 1, waiting)
	crawl.Release()
	assert.Equal(t, "fourth", receive(t, granted))
	held, waiting = poolState(pool)
	assert.Equal(t, 3, held)
	assert.Zero(t, waiting)
}

// A crawl joining a full pool syncs one file at once rather than waiting, and
// the pool drops back to its limit as the other crawl's files finish.
func TestFilePoolGrantsAJoiningCrawlAFileWhileAnotherHoldsEverySlot(t *testing.T) {
	pool := NewFilePool(2)
	first := pool.Join()
	acquireNow(t, first, 2)
	granted := make(chan string, 1)
	acquireAsync(t, first, "first extra", granted, 1)

	acquireNow(t, pool.Join(), 1)

	held, waiting := poolState(pool)
	assert.Equal(t, 3, held, "the joining crawl's file is past the limit")
	assert.Equal(t, 1, waiting)
	first.Release()
	held, waiting = poolState(pool)
	assert.Equal(t, 2, held, "no extra file is granted at the limit")
	assert.Equal(t, 1, waiting)
	first.Release()
	assert.Equal(t, "first extra", receive(t, granted), "a crawl's last file finishing promotes its waiter")
}

// Each crawl starts with one file and then asks for as many as it can get, so
// the pool settles at the limit or at one file per crawl, whichever is more.
func TestFilePoolSettlesAtTheLimitOrOneFilePerCrawl(t *testing.T) {
	tests := []struct {
		name   string
		limit  int
		crawls int
		want   int
	}{
		{name: "one crawl takes the limit", limit: 4, crawls: 1, want: 4},
		{name: "fewer crawls than the limit share it", limit: 4, crawls: 2, want: 4},
		{name: "as many crawls as the limit get one each", limit: 4, crawls: 4, want: 4},
		{name: "more crawls than the limit get one each", limit: 2, crawls: 5, want: 5},
		{name: "a limit of one gives each crawl one", limit: 1, crawls: 3, want: 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pool := NewFilePool(tt.limit)
			crawls := joinHolding(t, pool, tt.crawls)
			ctx, cancel := context.WithCancel(context.Background())
			var dispatchers sync.WaitGroup
			for _, crawl := range crawls {
				dispatchers.Go(func() {
					for {
						if err := crawl.Acquire(ctx); err != nil {
							return
						}
					}
				})
			}

			waitForWaiters(t, pool, tt.crawls)

			held, _ := poolState(pool)
			assert.Equal(t, tt.want, held)
			cancel()
			dispatchers.Wait()
			for _, crawl := range crawls {
				inFlight, queued := crawlState(crawl)
				assert.False(t, queued)
				for range inFlight {
					crawl.Release()
				}
			}
			held, waiting := poolState(pool)
			assert.Zero(t, held)
			assert.Zero(t, waiting)
		})
	}
}

// A crawl's waiter is owed its one file once its last file finishes, ahead of
// earlier waiters and even with the pool over its limit.
func TestFilePoolPromotesAWaiterWhenItsCrawlsLastFileFinishes(t *testing.T) {
	pool := NewFilePool(2)
	crawls := joinHolding(t, pool, 3)
	granted := make(chan string, 2)
	acquireAsync(t, crawls[1], "earlier waiter", granted, 1)
	acquireAsync(t, crawls[0], "promoted", granted, 2)

	crawls[0].Release()

	assert.Equal(t, "promoted", receive(t, granted))
	held, waiting := poolState(pool)
	assert.Equal(t, 3, held)
	assert.Equal(t, 1, waiting, "the earlier waiter still has a file in flight")
	inFlight, queued := crawlState(crawls[0])
	assert.Equal(t, 1, inFlight)
	assert.False(t, queued)
}

// Freed slots go to crawls asking for extra files in the order they asked.
func TestFilePoolGrantsExtraFilesInArrivalOrder(t *testing.T) {
	pool := NewFilePool(4)
	crawls := joinHolding(t, pool, 4)
	granted := make(chan string, 3)
	names := []string{"first", "second", "third"}
	for i, name := range names {
		acquireAsync(t, crawls[i+1], name, granted, i+1)
	}

	order := make([]string, 0, len(names))
	for _, crawl := range crawls[:3] {
		// No release promotes: crawls[0] has no waiter and the rest keep a file.
		crawl.Release()
		order = append(order, receive(t, granted))
	}

	assert.Equal(t, names, order)
}

// A crawl's first file is granted past the queue; its extra files are not.
func TestFilePoolFirstFileSkipsTheQueueButExtraFilesDoNot(t *testing.T) {
	pool := NewFilePool(3)
	crawls := joinHolding(t, pool, 3)
	granted := make(chan string, 2)
	acquireAsync(t, crawls[0], "queued first", granted, 1)
	late := pool.Join()

	acquireNow(t, late, 1)
	acquireAsync(t, late, "queued second", granted, 2)

	held, _ := poolState(pool)
	assert.Equal(t, 4, held)
	crawls[1].Release()
	crawls[2].Release()
	assert.Equal(t, "queued first", receive(t, granted))
	held, waiting := poolState(pool)
	assert.Equal(t, 3, held)
	assert.Equal(t, 1, waiting)
	crawls[0].Release()
	assert.Equal(t, "queued second", receive(t, granted))
}

func TestFilePoolRaisingTheLimitGrantsWaitersAtOnce(t *testing.T) {
	pool := NewFilePool(1)
	crawls := joinHolding(t, pool, 3)
	granted := make(chan string, 2)
	acquireAsync(t, crawls[0], "first", granted, 1)
	acquireAsync(t, crawls[1], "second", granted, 2)

	pool.SetLimit(5)

	assert.ElementsMatch(t, []string{"first", "second"}, []string{receive(t, granted), receive(t, granted)})
	held, waiting := poolState(pool)
	assert.Equal(t, 5, held)
	assert.Zero(t, waiting)
}

// Files in flight are kept; extra files wait until fewer than the new limit are in flight.
func TestFilePoolLoweringTheLimitKeepsFilesInFlight(t *testing.T) {
	pool := NewFilePool(4)
	busy := pool.Join()
	acquireNow(t, busy, 3)
	other := joinHolding(t, pool, 1)[0]
	pool.SetLimit(2)
	granted := make(chan string, 1)
	acquireAsync(t, busy, "waiter", granted, 1)

	busy.Release()
	held, waiting := poolState(pool)
	assert.Equal(t, 3, held)
	assert.Equal(t, 1, waiting, "three in flight is over the new limit")
	busy.Release()
	held, waiting = poolState(pool)
	assert.Equal(t, 2, held)
	assert.Equal(t, 1, waiting, "two in flight is at the new limit")
	other.Release()

	assert.Equal(t, "waiter", receive(t, granted))
	held, waiting = poolState(pool)
	assert.Equal(t, 2, held)
	assert.Zero(t, waiting)
}

func TestFilePoolCancelledWaiterLeavesNothingBehind(t *testing.T) {
	pool := NewFilePool(1)
	crawls := joinHolding(t, pool, 2)
	ctx, cancel := context.WithCancel(context.Background())
	cancelled := make(chan error, 1)
	go func() { cancelled <- crawls[0].Acquire(ctx) }()
	waitForWaiters(t, pool, 1)
	granted := make(chan string, 2)
	acquireAsync(t, crawls[1], "behind", granted, 2)

	cancel()
	select {
	case err := <-cancelled:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("the cancelled Acquire did not return")
	}

	_, queued := crawlState(crawls[0])
	assert.False(t, queued)
	_, waiting := poolState(pool)
	assert.Equal(t, 1, waiting)
	crawls[0].Release()
	held, waiting := poolState(pool)
	assert.Equal(t, 1, held, "the cancelled waiter must not be promoted")
	assert.Equal(t, 1, waiting)
	acquireNow(t, crawls[0], 1)
	crawls[0].Release()
	crawls[1].Release()
	assert.Equal(t, "behind", receive(t, granted), "the waiter behind the cancelled one is served")
	crawls[1].Release()
	held, waiting = poolState(pool)
	assert.Zero(t, held)
	assert.Zero(t, waiting)
}

// The file may reach a waiter just as it gives up; either way the waiter
// behind it must be served and nothing stays held.
func TestFilePoolWaiterCancelledAsItIsGrantedPassesTheFileOn(t *testing.T) {
	pool := NewFilePool(3)
	crawls := joinHolding(t, pool, 3)
	ctx, cancel := context.WithCancel(context.Background())
	cancelled := make(chan error, 1)
	go func() { cancelled <- crawls[1].Acquire(ctx) }()
	waitForWaiters(t, pool, 1)
	granted := make(chan string, 1)
	acquireAsync(t, crawls[2], "behind", granted, 2)

	cancel()
	crawls[0].Release()

	assert.Equal(t, "behind", receive(t, granted))
	select {
	case err := <-cancelled:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("the cancelled Acquire did not return")
	}
	crawls[1].Release()
	crawls[2].Release()
	crawls[2].Release()
	held, waiting := poolState(pool)
	assert.Zero(t, held)
	assert.Zero(t, waiting)
}

// A promotion may also land as the waiter gives up; the file goes back and the
// crawl is left with nothing.
func TestFilePoolWaiterCancelledAsItIsPromotedGivesTheFileBack(t *testing.T) {
	pool := NewFilePool(1)
	crawl := joinHolding(t, pool, 1)[0]
	ctx, cancel := context.WithCancel(context.Background())
	cancelled := make(chan error, 1)
	go func() { cancelled <- crawl.Acquire(ctx) }()
	waitForWaiters(t, pool, 1)

	cancel()
	crawl.Release()

	select {
	case err := <-cancelled:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("the cancelled Acquire did not return")
	}
	held, waiting := poolState(pool)
	assert.Zero(t, held)
	assert.Zero(t, waiting)
	inFlight, queued := crawlState(crawl)
	assert.Zero(t, inFlight)
	assert.False(t, queued)
}

func TestFilePoolAcquireFailsOnceCancelled(t *testing.T) {
	pool := NewFilePool(2)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := pool.Join().Acquire(ctx)

	require.ErrorIs(t, err, context.Canceled)
	held, _ := poolState(pool)
	assert.Zero(t, held)
}

func TestFilePoolLimitBelowOneMeansOne(t *testing.T) {
	tests := []struct {
		name string
		pool func() *FilePool
	}{
		{name: "created with zero", pool: func() *FilePool { return NewFilePool(0) }},
		{name: "set to zero", pool: func() *FilePool {
			pool := NewFilePool(4)
			pool.SetLimit(0)
			return pool
		}},
		{name: "set below zero", pool: func() *FilePool {
			pool := NewFilePool(4)
			pool.SetLimit(-3)
			return pool
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pool := tt.pool()
			crawl := pool.Join()
			acquireNow(t, crawl, 1)
			granted := make(chan string, 1)

			acquireAsync(t, crawl, "second", granted, 1)

			held, waiting := poolState(pool)
			assert.Equal(t, 1, held)
			assert.Equal(t, 1, waiting)
			crawl.Release()
			assert.Equal(t, "second", receive(t, granted))
		})
	}
}

func TestFilePoolReleaseWithoutAFilePanics(t *testing.T) {
	assert.PanicsWithValue(t, "unstructured: CrawlSlots released more files than held", NewFilePool(1).Join().Release)
}
