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
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"google.golang.org/api/googleapi"
)

func apiError(code int, reasons ...string) *googleapi.Error {
	apiErr := &googleapi.Error{Code: code, Header: http.Header{}}
	for _, reason := range reasons {
		apiErr.Errors = append(apiErr.Errors, googleapi.ErrorItem{Reason: reason})
	}
	return apiErr
}

// A rate limit or an outage must never be reported as the item being
// unshared, or users are told to fix sharing that is fine.
func TestIsAccessDenied(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"404 means missing or not shared", apiError(http.StatusNotFound, "notFound"), true},
		{"403 without a reason is denied", apiError(http.StatusForbidden), true},
		{"403 insufficient permissions is denied", apiError(http.StatusForbidden, "insufficientFilePermissions"), true},
		{"403 download restriction is denied", apiError(http.StatusForbidden, "cannotDownloadFile"), true},
		{"wrapped 404 is still denied", fmt.Errorf("getting metadata: %w", apiError(http.StatusNotFound)), true},
		{"403 rate limit is not denied", apiError(http.StatusForbidden, "rateLimitExceeded"), false},
		{"403 user rate limit is not denied", apiError(http.StatusForbidden, "userRateLimitExceeded"), false},
		{"403 daily limit is not denied", apiError(http.StatusForbidden, "dailyLimitExceeded"), false},
		{"403 export size limit is not denied", apiError(http.StatusForbidden, "exportSizeLimitExceeded"), false},
		{"403 disabled API is not denied", apiError(http.StatusForbidden, "accessNotConfigured"), false},
		{"403 missing scope is not denied", apiError(http.StatusForbidden, "insufficientPermissions"), false},
		{"403 domain policy is not denied", apiError(http.StatusForbidden, "domainPolicy"), false},
		{"403 download quota is not denied", apiError(http.StatusForbidden, "downloadQuotaExceeded"), false},
		{"403 unknown reason is not denied", apiError(http.StatusForbidden, "somethingNew"), false},
		{"429 is not denied", apiError(http.StatusTooManyRequests), false},
		{"500 is not denied", apiError(http.StatusInternalServerError), false},
		{"401 is not denied", apiError(http.StatusUnauthorized), false},
		{"a non-API error is not denied", errors.New("connection reset"), false},
		{"nil is not denied", nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsAccessDenied(tt.err); got != tt.want {
				t.Errorf("IsAccessDenied(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

func TestIsRetryable(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"429", apiError(http.StatusTooManyRequests), true},
		{"403 rate limit", apiError(http.StatusForbidden, "rateLimitExceeded"), true},
		{"403 user rate limit", apiError(http.StatusForbidden, "userRateLimitExceeded"), true},
		{"503", apiError(http.StatusServiceUnavailable), true},
		{"403 permission", apiError(http.StatusForbidden, "insufficientFilePermissions"), false},
		{"403 daily limit", apiError(http.StatusForbidden, "dailyLimitExceeded"), false},
		{"404", apiError(http.StatusNotFound), false},
		{"a non-API error", errors.New("boom"), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isRetryable(tt.err); got != tt.want {
				t.Errorf("isRetryable(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

func TestRetryDelayHonoursRetryAfterOnRateLimits(t *testing.T) {
	rateLimited := apiError(http.StatusForbidden, "userRateLimitExceeded")
	rateLimited.Header.Set("Retry-After", "7")
	if got := retryDelay(rateLimited, 0); got != 7*time.Second {
		t.Errorf("retryDelay = %v, want 7s from Retry-After", got)
	}

	outage := apiError(http.StatusServiceUnavailable)
	outage.Header.Set("Retry-After", "7")
	if got := retryDelay(outage, 2); got != 4*time.Second {
		t.Errorf("retryDelay = %v, want the 4s backoff for a 5xx", got)
	}
}

func TestRetryDelayBoundsRetryAfter(t *testing.T) {
	tests := []struct {
		retryAfter string
		want       time.Duration
	}{
		{"3600", maxRetryAfter},
		{"-5", 0},
		{"10", 10 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.retryAfter, func(t *testing.T) {
			rateLimited := apiError(http.StatusTooManyRequests)
			rateLimited.Header.Set("Retry-After", tt.retryAfter)
			if got := retryDelay(rateLimited, 0); got != tt.want {
				t.Errorf("retryDelay with Retry-After %s = %v, want %v", tt.retryAfter, got, tt.want)
			}
		})
	}
}

func TestWithRetryRetriesRateLimitedForbidden(t *testing.T) {
	calls := 0
	rateLimited := apiError(http.StatusForbidden, "rateLimitExceeded")
	rateLimited.Header.Set("Retry-After", "0")

	err := withRetry(context.Background(), 3, "op", func() error {
		calls++
		if calls == 1 {
			return rateLimited
		}
		return nil
	})
	if err != nil {
		t.Fatalf("withRetry returned %v, want success on the second attempt", err)
	}
	if calls != 2 {
		t.Errorf("calls = %d, want 2", calls)
	}
}

func TestWithRetryDoesNotRetryPermissionDenied(t *testing.T) {
	calls := 0
	denied := apiError(http.StatusForbidden, "insufficientFilePermissions")

	err := withRetry(context.Background(), 3, "op", func() error {
		calls++
		return denied
	})
	if !errors.Is(err, denied) {
		t.Fatalf("withRetry returned %v, want the permission error", err)
	}
	if calls != 1 {
		t.Errorf("calls = %d, want 1", calls)
	}
}

func response(code int, body string, header http.Header) *http.Response {
	if header == nil {
		header = http.Header{}
	}
	return &http.Response{
		StatusCode: code,
		Header:     header,
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

func TestExportErrorKeepsTheStatusAndHeaders(t *testing.T) {
	header := http.Header{}
	header.Set("Retry-After", "3")

	err := exportError(response(http.StatusTooManyRequests, "<html>slow down</html>", header))

	var apiErr *googleapi.Error
	if !errors.As(err, &apiErr) {
		t.Fatalf("exportError returned %T, want *googleapi.Error", err)
	}
	if apiErr.Code != http.StatusTooManyRequests {
		t.Errorf("Code = %d, want 429", apiErr.Code)
	}
	if !isRetryable(err) {
		t.Error("a rate-limited export must be retryable")
	}
	if retryDelay(err, 0) != 3*time.Second {
		t.Error("Retry-After header was not honoured")
	}
}

func TestExportErrorFromAnHTMLPage(t *testing.T) {
	page := "<html>Sorry, the file you have requested does not exist.</html>"
	err := exportError(response(http.StatusNotFound, page, nil))

	var apiErr *googleapi.Error
	if !errors.As(err, &apiErr) {
		t.Fatalf("exportError returned %T, want *googleapi.Error", err)
	}
	if !IsAccessDenied(err) {
		t.Error("a 404 export must read as access denied")
	}
	if apiErr.Body != "" || strings.Contains(apiErr.Error(), "<html>") {
		t.Errorf("error %q must not carry the HTML page", apiErr.Error())
	}
	if apiErr.Message != "export returned HTTP 404" {
		t.Errorf("Message = %q", apiErr.Message)
	}
}

// stalledBody is a response body that never delivers data, and records
// whether it was read or closed.
type stalledBody struct {
	read, closed bool
}

func (b *stalledBody) Read([]byte) (int, error) {
	b.read = true
	select {} // a hung server: blocks forever
}

func (b *stalledBody) Close() error {
	b.closed = true
	return nil
}

// A failed export must return at once even if the server stalls mid-body,
// and must release the connection.
func TestExportErrorDoesNotReadAStalledBody(t *testing.T) {
	body := &stalledBody{}
	resp := &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{}, Body: body}

	if err := exportError(resp); !IsAccessDenied(err) {
		t.Fatalf("exportError returned %v, want an access-denied error", err)
	}
	if body.read {
		t.Error("the error body was read")
	}
	if !body.closed {
		t.Error("the response body was not closed")
	}
}

func TestDownloadable(t *testing.T) {
	tests := []struct {
		mimeType string
		want     bool
	}{
		{"application/pdf", true},
		{"text/csv", true},
		{"application/vnd.google-apps.document", true},
		{"application/vnd.google-apps.spreadsheet", true},
		{"application/vnd.google-apps.form", false},
		{"application/vnd.google-apps.site", false},
		{"application/vnd.google-apps.folder", false},
		{"application/vnd.google-apps.shortcut", false},
	}
	for _, tt := range tests {
		t.Run(tt.mimeType, func(t *testing.T) {
			if got := Downloadable(tt.mimeType); got != tt.want {
				t.Errorf("Downloadable(%q) = %v, want %v", tt.mimeType, got, tt.want)
			}
		})
	}
}
