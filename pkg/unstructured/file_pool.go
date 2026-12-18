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
	"slices"
	"sync"
)

// FilePool limits how many files every crawl sharing it syncs at once. Slots
// are granted in the order they were asked for, and the limit can change while
// slots are held. Create one with NewFilePool; it is safe for concurrent use.
type FilePool struct {
	mu      sync.Mutex
	limit   int
	inUse   int
	waiters []chan struct{}
}

// NewFilePool returns a pool of limit slots; a limit below 1 means 1.
func NewFilePool(limit int) *FilePool {
	return &FilePool{limit: max(limit, 1)}
}

// Acquire waits for a slot, behind any earlier caller still waiting. If ctx is
// done first it returns ctx.Err() and holds no slot.
func (p *FilePool) Acquire(ctx context.Context) error {
	done := ctx.Done()
	p.mu.Lock()
	select {
	case <-done:
		// Fail even with a free slot, as semaphore.Weighted does.
		p.mu.Unlock()
		return ctx.Err()
	default:
	}
	if p.inUse < p.limit && len(p.waiters) == 0 {
		p.inUse++
		p.mu.Unlock()
		return nil
	}
	ready := make(chan struct{})
	p.waiters = append(p.waiters, ready)
	p.mu.Unlock()

	select {
	case <-ready:
		// select picks either case when both are ready, so a caller that has
		// given up is never handed a slot.
		select {
		case <-done:
			p.Release()
			return ctx.Err()
		default:
			return nil
		}
	case <-done:
		p.mu.Lock()
		defer p.mu.Unlock()
		select {
		case <-ready:
			// Granted while ctx was ending: pass the slot to the next waiter.
			p.inUse--
			p.grant()
		default:
			p.waiters = slices.DeleteFunc(p.waiters, func(waiter chan struct{}) bool { return waiter == ready })
		}
		return ctx.Err()
	}
}

// Release gives back a slot taken by Acquire. It panics if none is held.
func (p *FilePool) Release() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.inUse < 1 {
		panic("unstructured: FilePool released more slots than held")
	}
	p.inUse--
	p.grant()
}

// SetLimit changes the limit for every later grant; a limit below 1 means 1.
// Lowering it takes back no slot already held.
func (p *FilePool) SetLimit(limit int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.limit = max(limit, 1)
	p.grant()
}

// grant hands free slots to waiters in order. The caller holds mu.
func (p *FilePool) grant() {
	for p.inUse < p.limit && len(p.waiters) > 0 {
		p.inUse++
		close(p.waiters[0])
		p.waiters = p.waiters[1:]
	}
}
