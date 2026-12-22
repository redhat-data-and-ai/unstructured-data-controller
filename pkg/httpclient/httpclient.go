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

package httpclient

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"time"

	"github.com/hashicorp/go-retryablehttp"
)

// Client is the part of *http.Client that the service clients call.
type Client interface {
	Do(req *http.Request) (*http.Response, error)
}

// Default retry settings for external service calls.
const (
	DefaultRetryMax         = 7
	DefaultRetryInitialWait = 1 * time.Second
	DefaultRetryMaxWait     = 2 * time.Minute

	// maxErrorBody bounds how much of a 429 or 5xx body is kept for the caller.
	maxErrorBody = 64 << 10
)

// sharedTransport pools connections across every client New returns, since
// callers build clients per request.
var sharedTransport http.RoundTripper = bufferRetryableBodies{next: http.DefaultTransport.(*http.Transport).Clone()}

// bufferRetryableBodies reads a 429 or 5xx body within the attempt, so a body
// that stalls fails that attempt with its timeout. Left to the library, it would
// be drained after the retry decision, and a stall retried at full timeout cost.
type bufferRetryableBodies struct {
	next http.RoundTripper
}

func (b bufferRetryableBodies) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := b.next.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusTooManyRequests && resp.StatusCode < http.StatusInternalServerError {
		return resp, nil
	}

	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
	closeErr := resp.Body.Close()
	if readErr != nil {
		return nil, readErr
	}
	if closeErr != nil {
		return nil, closeErr
	}
	resp.Body = io.NopCloser(bytes.NewReader(body))
	return resp, nil
}

// Policy sets how many times a request is retried and the bounds on the wait
// between attempts.
type Policy struct {
	RetryMax int
	WaitMin  time.Duration
	WaitMax  time.Duration
}

// DefaultPolicy returns the retry policy used when a client config leaves its
// policy unset.
func DefaultPolicy() Policy {
	return Policy{RetryMax: DefaultRetryMax, WaitMin: DefaultRetryInitialWait, WaitMax: DefaultRetryMaxWait}
}

// PolicyOrDefault returns *policy, or DefaultPolicy when policy is nil.
func PolicyOrDefault(policy *Policy) Policy {
	if policy == nil {
		return DefaultPolicy()
	}
	return *policy
}

// New returns an *http.Client that retries transient failures (429, 5xx,
// connection errors) under policy. timeout applies to each attempt, and an
// attempt that times out is not retried.
//
// Once retries run out the final response is returned rather than an error,
// so callers read its status and body exactly as they would without retry.
func New(timeout time.Duration, policy Policy) *http.Client {
	retryClient := retryablehttp.NewClient()
	retryClient.RetryMax = policy.RetryMax
	retryClient.RetryWaitMin = policy.WaitMin
	retryClient.RetryWaitMax = policy.WaitMax
	retryClient.Backoff = cappedJitterBackoff
	retryClient.CheckRetry = retryUnlessTimeout
	retryClient.ErrorHandler = retryablehttp.PassthroughErrorHandler
	// Callers log through controller-runtime's logger.
	retryClient.Logger = nil
	retryClient.HTTPClient.Transport = sharedTransport
	retryClient.HTTPClient.Timeout = timeout
	return retryClient.StandardClient()
}

// retryUnlessTimeout is the library's default policy, except that a request
// which already ran out its timeout is not sent again: it would most likely
// time out again, and a slow POST is billed each time.
func retryUnlessTimeout(ctx context.Context, resp *http.Response, err error) (bool, error) {
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return false, err
	}
	return retryablehttp.DefaultRetryPolicy(ctx, resp, err)
}

// cappedJitterBackoff is exponential backoff with up to 50% added jitter, so
// concurrent reconcilers do not retry in lockstep. The cap is applied last,
// because the library's own backoff honours Retry-After without one.
func cappedJitterBackoff(minWait, maxWait time.Duration, attempt int, resp *http.Response) time.Duration {
	wait := retryablehttp.DefaultBackoff(minWait, maxWait, attempt, resp)
	if wait > 0 {
		wait += time.Duration(rand.Int64N(int64(wait)/2 + 1)) //nolint:gosec // G404: jitter, not a secret
	}
	return min(wait, maxWait)
}
