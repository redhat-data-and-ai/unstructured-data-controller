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

	"github.com/go-logr/logr"
)

// crawlProgress counts what a running crawl has stored and flushes it to
// status.filesProcessed each time another batchSize items have been stored.
// It is safe for concurrent use.
type crawlProgress struct {
	batchSize int64
	// flush adds count to status.filesProcessed.
	flush  func(count int64) error
	logger logr.Logger

	mu sync.Mutex
	// total is everything reported; flushed is the part already in status.
	total   int64
	flushed int64
	// nextFlushAt is the total at which the next flush is due. A failed flush
	// moves it on too, so an unreachable API server is retried once per batch,
	// not on every stored file.
	nextFlushAt int64
}

func newCrawlProgress(logger logr.Logger, batchSize int64, flush func(count int64) error) *crawlProgress {
	return &crawlProgress{batchSize: batchSize, flush: flush, logger: logger, nextFlushAt: batchSize}
}

// add records count more stored items, flushing once a batch is due. It
// matches unstructured.ProgressFunc.
func (p *crawlProgress) add(count int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.total += int64(count)
	if p.total < p.nextFlushAt {
		return
	}
	p.nextFlushAt = p.total + p.batchSize

	pending := p.total - p.flushed
	// Held across the flush: StatusPatch has no conflict check, so concurrent
	// patches of one object would overwrite each other's counts.
	if err := p.flush(pending); err != nil {
		// Not returned: the amount stays pending for the next batch or the
		// final status patch.
		p.logger.Error(err, "failed to report crawl progress", "pending", pending)
		return
	}
	p.flushed = p.total
	p.logger.Info("reported crawl progress", "added", pending, "storedThisCrawl", p.total)
}

// unflushed returns what has been reported but not yet flushed, for the final
// status patch to add.
func (p *crawlProgress) unflushed() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.total - p.flushed
}
