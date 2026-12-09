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
	"net/http"

	"google.golang.org/api/googleapi"
)

// ErrNotDownloadable means Drive has no way to hand over a file's content,
// as with Forms and Sites.
var ErrNotDownloadable = errors.New("file type cannot be downloaded")

// rateLimitReasons are the 403 reasons Drive uses for rate limits, which
// Google says to retry with backoff.
var rateLimitReasons = map[string]bool{
	"rateLimitExceeded":     true,
	"userRateLimitExceeded": true,
}

// deniedReasons are the 403 reasons that are about the caller's access to the
// item itself. Others, such as a disabled API, a missing scope or a quota,
// say nothing about the item and must not be reported as it being unshared.
var deniedReasons = map[string]bool{
	"insufficientFilePermissions": true,
	"appNotAuthorizedToFile":      true,
	"cannotDownloadFile":          true,
	"forbidden":                   true,
	"notFound":                    true,
}

// IsAccessDenied reports whether err means the caller cannot read the item:
// a 404, which Drive returns for both a missing and an unshared item, or a 403
// that carries no reason or an item-level access reason. A reasonless 403 is
// what the Docs export URLs return for an unshared file. Any other error,
// including one that merely exhausted its retries, returns false.
func IsAccessDenied(err error) bool {
	var apiErr *googleapi.Error
	if !errors.As(err, &apiErr) {
		return false
	}
	switch apiErr.Code {
	case http.StatusNotFound:
		return true
	case http.StatusForbidden:
		if len(apiErr.Errors) == 0 {
			return true
		}
		for _, item := range apiErr.Errors {
			if deniedReasons[item.Reason] {
				return true
			}
		}
		return false
	default:
		return false
	}
}

// isRateLimited reports whether apiErr is a 429, or a 403 carrying one of
// Drive's rate-limit reasons.
func isRateLimited(apiErr *googleapi.Error) bool {
	if apiErr.Code == http.StatusTooManyRequests {
		return true
	}
	if apiErr.Code != http.StatusForbidden {
		return false
	}
	for _, item := range apiErr.Errors {
		if rateLimitReasons[item.Reason] {
			return true
		}
	}
	return false
}
