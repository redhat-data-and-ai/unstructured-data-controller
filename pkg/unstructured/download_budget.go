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
	"fmt"
	"os"
	"strconv"
	"strings"

	"golang.org/x/sync/semaphore"
)

// DownloadBudget bounds the bytes of source files that the downloads sharing
// it hold in memory at once. A nil DownloadBudget is unlimited.
type DownloadBudget struct {
	bytes *semaphore.Weighted
	size  int64
}

// NewDownloadBudget sizes a budget from the cgroup v2 memory limit in the file
// at memoryMaxPath. It fails when the file is missing, says "max" or holds no
// valid limit.
func NewDownloadBudget(memoryMaxPath string) (*DownloadBudget, error) {
	data, err := os.ReadFile(memoryMaxPath)
	if err != nil {
		return nil, fmt.Errorf("reading the memory limit: %w", err)
	}
	value := strings.TrimSpace(string(data))
	if value == "max" {
		return nil, fmt.Errorf("%s sets no memory limit", memoryMaxPath)
	}
	limit, err := strconv.ParseInt(value, 10, 64)
	if err != nil || limit <= 0 {
		return nil, fmt.Errorf("%s holds %q, not a memory limit", memoryMaxPath, value)
	}
	// A fifth, as io.ReadAll can hold up to about two and a half times what it
	// reads and half the limit is left for the rest of the manager.
	return newBudget(limit / 5), nil
}

func newBudget(size int64) *DownloadBudget {
	return &DownloadBudget{bytes: semaphore.NewWeighted(size), size: size}
}

// Size is the number of bytes the budget holds.
func (b *DownloadBudget) Size() int64 {
	return b.size
}

// Reserve blocks until n bytes are free, reserves them and returns a func that
// releases them, or returns ctx's error once ctx is done. A reservation larger
// than the whole budget is clamped to it, so it runs alone rather than never.
// A nil budget, or n <= 0, reserves nothing.
func (b *DownloadBudget) Reserve(ctx context.Context, n int64) (func(), error) {
	if b == nil || n <= 0 {
		return func() {}, nil
	}
	reservation := min(n, b.size)
	if err := b.bytes.Acquire(ctx, reservation); err != nil {
		return nil, err
	}
	return func() { b.bytes.Release(reservation) }, nil
}
