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

package google

import (
	"errors"
	"fmt"
	"testing"

	"google.golang.org/api/googleapi"
)

func forbidden(reason string) error {
	return &googleapi.Error{Code: 403, Errors: []googleapi.ErrorItem{{Reason: reason}}}
}

func TestIsRetryable(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "429 too many requests", err: &googleapi.Error{Code: 429}, want: true},
		{name: "503 unavailable", err: &googleapi.Error{Code: 503}, want: true},
		{name: "403 per-user rate limit", err: forbidden("userRateLimitExceeded"), want: true},
		{name: "403 project rate limit", err: forbidden("rateLimitExceeded"), want: true},
		{
			name: "a wrapped 403 rate limit",
			err:  fmt.Errorf("listing folder: %w", forbidden("userRateLimitExceeded")),
			want: true,
		},
		// Retrying cannot grant access the account does not have.
		{name: "403 missing file permission", err: forbidden("insufficientFilePermissions"), want: false},
		// Google advises sending fewer sharing emails, not backing off.
		{name: "403 sharing rate limit", err: forbidden("sharingRateLimitExceeded"), want: false},
		{name: "404 not found", err: &googleapi.Error{Code: 404}, want: false},
		{name: "not an API error", err: errors.New("connection reset"), want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isRetryable(tt.err); got != tt.want {
				t.Errorf("isRetryable(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}
