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
	"sync"
	"time"

	"github.com/go-logr/logr"
)

// crawlProgress counts what a running crawl has stored and, while started,
// flushes it to status.filesProcessed on every tick from a single goroutine.
// add is safe for concurrent use.
type crawlProgress struct {
	// flush adds count to status.filesProcessed.
	flush  func(count int64) error
	logger logr.Logger

	mu sync.Mutex
	// total is everything reported; flushed is the part already in status.
	total   int64
	flushed int64

	quit chan struct{}
	done chan struct{}
}

func newCrawlProgress(logger logr.Logger, flush func(count int64) error) *crawlProgress {
	return &crawlProgress{flush: flush, logger: logger}
}

// add records count more stored items. It matches unstructured.ProgressFunc.
func (p *crawlProgress) add(count int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.total += int64(count)
}

// during calls run while flushing every interval, and returns what is left for
// the final status patch. A run shorter than the interval never flushes.
func (p *crawlProgress) during(interval time.Duration, run func()) int64 {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	p.start(ticker.C)
	run()
	return p.stop()
}

// start flushes pending progress on every tick until stop is called.
func (p *crawlProgress) start(ticks <-chan time.Time) {
	p.quit = make(chan struct{})
	p.done = make(chan struct{})
	go func() {
		defer close(p.done)
		for {
			select {
			case <-ticks:
				p.flushPending()
			case <-p.quit:
				return
			}
		}
	}()
}

// stop ends the flushing goroutine, waiting out a flush in progress so the
// caller can patch the object again, and returns what is still unflushed.
func (p *crawlProgress) stop() int64 {
	close(p.quit)
	<-p.done
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.total - p.flushed
}

func (p *crawlProgress) flushPending() {
	p.mu.Lock()
	pending := p.total - p.flushed
	p.mu.Unlock()
	if pending <= 0 {
		return
	}
	// Not under mu, so adds from the sync never wait on the API server.
	if err := p.flush(pending); err != nil {
		// Not returned: the amount stays pending for the next tick or the
		// final status patch.
		p.logger.Error(err, "failed to report crawl progress", "pending", pending)
		return
	}
	p.mu.Lock()
	p.flushed += pending
	total := p.total
	p.mu.Unlock()
	p.logger.Info("reported crawl progress", "added", pending, "storedThisCrawl", total)
}
