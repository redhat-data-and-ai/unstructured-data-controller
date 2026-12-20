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

// crawlProgress counts what a running crawl has stored and flushes it to
// status.filesProcessed at most once per interval, so a crawl shorter than the
// interval patches only once, at its end. It is safe for concurrent use.
type crawlProgress struct {
	interval time.Duration
	// flush adds count to status.filesProcessed.
	flush  func(count int64) error
	now    func() time.Time
	logger logr.Logger

	mu sync.Mutex
	// total is everything reported; flushed is the part already in status.
	total   int64
	flushed int64
	// lastAttempt starts at the crawl's start. Failed flushes move it too, so
	// an unreachable API server is not retried on every stored file.
	lastAttempt time.Time
}

func newCrawlProgress(
	logger logr.Logger, interval time.Duration, now func() time.Time, flush func(count int64) error,
) *crawlProgress {
	return &crawlProgress{interval: interval, flush: flush, now: now, logger: logger, lastAttempt: now()}
}

// add records count more stored items, flushing if one is due. It matches
// unstructured.ProgressFunc.
func (p *crawlProgress) add(count int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.total += int64(count)

	pending := p.total - p.flushed
	if pending <= 0 {
		return
	}
	now := p.now()
	if now.Sub(p.lastAttempt) < p.interval {
		return
	}
	p.lastAttempt = now
	// Held across the flush: StatusPatch has no conflict check, so concurrent
	// patches of one object would overwrite each other's counts.
	if err := p.flush(pending); err != nil {
		// Not returned: the amount stays pending for the next flush or the
		// final status patch.
		p.logger.Error(err, "failed to report crawl progress", "pending", pending)
		return
	}
	p.flushed += pending
	p.logger.Info("reported crawl progress", "added", pending, "storedThisCrawl", p.total)
}

// unflushed returns what has been reported but not yet flushed, for the final
// status patch to add.
func (p *crawlProgress) unflushed() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.total - p.flushed
}
