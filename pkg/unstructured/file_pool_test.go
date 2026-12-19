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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// poolState returns how many slots are held and how many callers are waiting.
func poolState(pool *FilePool) (held, waiting int) {
	pool.mu.Lock()
	defer pool.mu.Unlock()
	return pool.inUse, len(pool.waiters)
}

// waitForWaiters returns once n callers are waiting on pool.
func waitForWaiters(t *testing.T, pool *FilePool, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, waiting := poolState(pool); waiting == n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("never saw %d callers waiting", n)
		}
		runtime.Gosched()
	}
}

// acquireAsync starts an Acquire expected to wait and returns once waiting
// callers are queued; name is sent on granted when the slot is given.
func acquireAsync(t *testing.T, pool *FilePool, name string, granted chan<- string, waiting int) {
	t.Helper()
	go func() {
		if err := pool.Acquire(context.Background()); err != nil {
			t.Errorf("acquire %s: %v", name, err)
			return
		}
		granted <- name
	}()
	waitForWaiters(t, pool, waiting)
}

func receive(t *testing.T, granted <-chan string) string {
	t.Helper()
	select {
	case name := <-granted:
		return name
	case <-time.After(5 * time.Second):
		t.Fatal("no slot was granted")
		return ""
	}
}

func holdAll(t *testing.T, pool *FilePool, n int) {
	t.Helper()
	for range n {
		require.NoError(t, pool.Acquire(context.Background()))
	}
}

func TestFilePoolGrantsExactlyTheLimit(t *testing.T) {
	pool := NewFilePool(3)
	holdAll(t, pool, 3)
	granted := make(chan string, 1)

	acquireAsync(t, pool, "fourth", granted, 1)

	held, waiting := poolState(pool)
	assert.Equal(t, 3, held)
	assert.Equal(t, 1, waiting)
	pool.Release()
	assert.Equal(t, "fourth", receive(t, granted))
	held, waiting = poolState(pool)
	assert.Equal(t, 3, held)
	assert.Zero(t, waiting)
}

func TestFilePoolGrantsInArrivalOrder(t *testing.T) {
	pool := NewFilePool(1)
	holdAll(t, pool, 1)
	granted := make(chan string, 3)
	for i, name := range []string{"first", "second", "third"} {
		acquireAsync(t, pool, name, granted, i+1)
	}

	order := make([]string, 0, 3)
	for range 3 {
		pool.Release()
		order = append(order, receive(t, granted))
	}

	assert.Equal(t, []string{"first", "second", "third"}, order)
}

func TestFilePoolRaisingTheLimitGrantsWaitersAtOnce(t *testing.T) {
	pool := NewFilePool(1)
	holdAll(t, pool, 1)
	granted := make(chan string, 2)
	acquireAsync(t, pool, "first", granted, 1)
	acquireAsync(t, pool, "second", granted, 2)

	pool.SetLimit(3)

	assert.ElementsMatch(t, []string{"first", "second"}, []string{receive(t, granted), receive(t, granted)})
	held, waiting := poolState(pool)
	assert.Equal(t, 3, held)
	assert.Zero(t, waiting)
}

// Slots already held are kept; new ones wait until fewer than the new limit are held.
func TestFilePoolLoweringTheLimitKeepsHeldSlots(t *testing.T) {
	pool := NewFilePool(3)
	holdAll(t, pool, 3)
	pool.SetLimit(1)
	granted := make(chan string, 1)
	acquireAsync(t, pool, "waiter", granted, 1)

	pool.Release()
	held, waiting := poolState(pool)
	assert.Equal(t, 2, held)
	assert.Equal(t, 1, waiting, "two held is still over the new limit")
	pool.Release()
	held, waiting = poolState(pool)
	assert.Equal(t, 1, held)
	assert.Equal(t, 1, waiting, "one held is at the new limit")
	pool.Release()

	assert.Equal(t, "waiter", receive(t, granted))
	held, waiting = poolState(pool)
	assert.Equal(t, 1, held)
	assert.Zero(t, waiting)
}

func TestFilePoolCancelledWaiterLeavesNothingBehind(t *testing.T) {
	pool := NewFilePool(1)
	holdAll(t, pool, 1)
	ctx, cancel := context.WithCancel(context.Background())
	cancelled := make(chan error, 1)
	go func() { cancelled <- pool.Acquire(ctx) }()
	waitForWaiters(t, pool, 1)
	granted := make(chan string, 1)
	acquireAsync(t, pool, "behind", granted, 2)

	cancel()
	select {
	case err := <-cancelled:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("the cancelled Acquire did not return")
	}
	waitForWaiters(t, pool, 1)
	pool.Release()

	assert.Equal(t, "behind", receive(t, granted), "the waiter behind the cancelled one is served")
	pool.Release()
	held, waiting := poolState(pool)
	assert.Zero(t, held, "the cancelled waiter must not keep a slot")
	assert.Zero(t, waiting)
}

// The slot may reach a waiter just as it gives up; either way the waiter
// behind it must be served and nothing stays held.
func TestFilePoolWaiterCancelledAsItIsGrantedPassesTheSlotOn(t *testing.T) {
	pool := NewFilePool(1)
	holdAll(t, pool, 1)
	ctx, cancel := context.WithCancel(context.Background())
	cancelled := make(chan error, 1)
	go func() { cancelled <- pool.Acquire(ctx) }()
	waitForWaiters(t, pool, 1)
	granted := make(chan string, 1)
	acquireAsync(t, pool, "behind", granted, 2)

	cancel()
	pool.Release()

	assert.Equal(t, "behind", receive(t, granted))
	select {
	case err := <-cancelled:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("the cancelled Acquire did not return")
	}
	pool.Release()
	held, waiting := poolState(pool)
	assert.Zero(t, held)
	assert.Zero(t, waiting)
}

func TestFilePoolAcquireFailsOnceCancelled(t *testing.T) {
	pool := NewFilePool(2)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := pool.Acquire(ctx)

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
			holdAll(t, pool, 1)
			granted := make(chan string, 1)

			acquireAsync(t, pool, "second", granted, 1)

			held, waiting := poolState(pool)
			assert.Equal(t, 1, held)
			assert.Equal(t, 1, waiting)
			pool.Release()
			assert.Equal(t, "second", receive(t, granted))
		})
	}
}

func TestFilePoolReleaseWithoutASlotPanics(t *testing.T) {
	assert.PanicsWithValue(t, "unstructured: FilePool released more slots than held", NewFilePool(1).Release)
}
