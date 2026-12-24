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

// FilePool limits how many files the crawls that Join it sync at once. A
// crawl with no file in flight is always granted one, even past the limit, so
// no crawl syncs slower than one file at a time; its further files wait in
// arrival order until fewer than the limit are in flight. Create one with
// NewFilePool; it is safe for concurrent use.
//
// In flight settles at max(limit, crawls syncing). Each crawl that joins while
// others hold extra files adds one above that until those extras finish.
type FilePool struct {
	mu    sync.Mutex
	limit int
	inUse int
	// queue holds the crawls waiting for an extra file, in arrival order.
	queue []*CrawlSlots
}

// CrawlSlots is one crawl's share of a FilePool. Acquire must be called from
// one goroutine at a time; Release may be called from any.
type CrawlSlots struct {
	pool *FilePool
	// inFlight and ready are guarded by pool.mu; ready is set while queued.
	inFlight int
	ready    chan struct{}
}

// NewFilePool returns a pool of limit slots; a limit below 1 means 1.
func NewFilePool(limit int) *FilePool {
	return &FilePool{limit: max(limit, 1)}
}

// Join returns a new crawl's share of the pool, holding no file.
func (p *FilePool) Join() *CrawlSlots {
	return &CrawlSlots{pool: p}
}

// SetLimit changes the limit for every later grant; a limit below 1 means 1.
// Lowering it takes back no file already in flight.
func (p *FilePool) SetLimit(limit int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.limit = max(limit, 1)
	p.grantQueued()
}

// grantQueued grants extra files to queued crawls in order while the pool is
// under its limit. The caller holds mu.
func (p *FilePool) grantQueued() {
	for p.inUse < p.limit && len(p.queue) > 0 {
		next := p.queue[0]
		p.queue = p.queue[1:]
		next.grant()
	}
}

// dequeue removes c from the queue. The caller holds mu.
func (p *FilePool) dequeue(c *CrawlSlots) {
	p.queue = slices.DeleteFunc(p.queue, func(queued *CrawlSlots) bool { return queued == c })
}

// Acquire returns once the crawl may sync one more file: at once when it has
// none in flight, otherwise behind earlier waiters until the pool is under its
// limit. If ctx is done first it returns ctx.Err() and holds nothing more.
func (c *CrawlSlots) Acquire(ctx context.Context) error {
	pool := c.pool
	done := ctx.Done()
	pool.mu.Lock()
	select {
	case <-done:
		// Fail even with a free slot, as semaphore.Weighted does.
		pool.mu.Unlock()
		return ctx.Err()
	default:
	}
	if c.inFlight == 0 || (pool.inUse < pool.limit && len(pool.queue) == 0) {
		c.take()
		pool.mu.Unlock()
		return nil
	}
	ready := make(chan struct{})
	c.ready = ready
	pool.queue = append(pool.queue, c)
	pool.mu.Unlock()

	select {
	case <-ready:
		// select picks either case when both are ready, so a caller that has
		// given up is never handed a file.
		select {
		case <-done:
			c.Release()
			return ctx.Err()
		default:
			return nil
		}
	case <-done:
		pool.mu.Lock()
		defer pool.mu.Unlock()
		select {
		case <-ready:
			// Granted while ctx was ending: give the file back.
			c.releaseLocked()
		default:
			pool.dequeue(c)
			c.ready = nil
		}
		return ctx.Err()
	}
}

// Release gives back a file granted by Acquire. It panics if none is held.
func (c *CrawlSlots) Release() {
	c.pool.mu.Lock()
	defer c.pool.mu.Unlock()
	c.releaseLocked()
}

// releaseLocked is Release with pool.mu held.
func (c *CrawlSlots) releaseLocked() {
	pool := c.pool
	if c.inFlight < 1 {
		panic("unstructured: CrawlSlots released more files than held")
	}
	c.inFlight--
	pool.inUse--
	if c.inFlight == 0 && c.ready != nil {
		// The crawl's waiter is now owed its one file, ahead of the queue.
		pool.dequeue(c)
		c.grant()
	}
	pool.grantQueued()
}

// take counts one more file in flight. The caller holds pool.mu.
func (c *CrawlSlots) take() {
	c.inFlight++
	c.pool.inUse++
}

// grant hands a file to the crawl's waiter, already out of the queue. The
// caller holds pool.mu.
func (c *CrawlSlots) grant() {
	c.take()
	close(c.ready)
	c.ready = nil
}
