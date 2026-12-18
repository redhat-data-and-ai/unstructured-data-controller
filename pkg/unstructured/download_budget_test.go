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
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// reserved reports how many bytes of budget are reserved, from the largest
// reservation that would still succeed.
func reserved(budget *DownloadBudget) int64 {
	for free := budget.size; free > 0; free-- {
		if budget.bytes.TryAcquire(free) {
			budget.bytes.Release(free)
			return budget.size - free
		}
	}
	return budget.size
}

func TestNewDownloadBudget(t *testing.T) {
	tests := []struct {
		name string
		// memoryMax is the file's contents; empty leaves the file out.
		memoryMax string
		wantSize  int64
		wantErr   string
	}{
		{"a limit gives a budget of a fifth of it", "8589934592\n", 1717986918, ""},
		{"max sets no limit, so no budget", "max\n", 0, "sets no memory limit"},
		{"a value that is not a number gives no budget", "8Gi\n", 0, `holds "8Gi", not a memory limit`},
		{"a negative value gives no budget", "-8589934592\n", 0, `holds "-8589934592", not a memory limit`},
		{"a missing file gives no budget", "", 0, "no such file or directory"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			memoryMaxPath := filepath.Join(t.TempDir(), "memory.max")
			if tt.memoryMax != "" {
				require.NoError(t, os.WriteFile(memoryMaxPath, []byte(tt.memoryMax), 0o600))
			}

			budget, err := NewDownloadBudget(memoryMaxPath)

			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				assert.Nil(t, budget)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantSize, budget.size)
		})
	}
}

func TestDownloadBudgetReserve(t *testing.T) {
	t.Run("a wait for a spent budget ends with the context's error", func(t *testing.T) {
		budget := newBudget(10)
		release, err := budget.Reserve(t.Context(), 10)
		require.NoError(t, err)
		defer release()
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()

		_, err = budget.Reserve(ctx, 1)

		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Equal(t, int64(10), reserved(budget), "a wait that ends must reserve nothing")
	})

	t.Run("a waiting reservation goes ahead once the budget is released", func(t *testing.T) {
		budget := newBudget(10)
		release, err := budget.Reserve(t.Context(), 10)
		require.NoError(t, err)
		waited := make(chan error)
		go func() {
			_, err := budget.Reserve(t.Context(), 10)
			waited <- err
		}()
		select {
		case err := <-waited:
			t.Fatalf("the reservation went ahead before the budget was released: %v", err)
		case <-time.After(20 * time.Millisecond):
		}

		release()

		require.NoError(t, <-waited)
		assert.Equal(t, int64(10), reserved(budget))
	})

	t.Run("a reservation larger than the budget is clamped to it", func(t *testing.T) {
		budget := newBudget(10)
		// Unclamped, the reservation would wait for ever; fail instead.
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()

		release, err := budget.Reserve(ctx, 25)

		require.NoError(t, err)
		assert.Equal(t, int64(10), reserved(budget))
		release()
		assert.Zero(t, reserved(budget))
	})

	t.Run("a size of zero or less reserves nothing", func(t *testing.T) {
		budget := newBudget(10)

		release, err := budget.Reserve(t.Context(), -1)

		require.NoError(t, err)
		assert.Zero(t, reserved(budget))
		release()
	})

	t.Run("a nil budget is unlimited", func(t *testing.T) {
		var budget *DownloadBudget

		release, err := budget.Reserve(t.Context(), 1<<40)

		require.NoError(t, err)
		release()
	})
}
