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

package main

import (
	"context"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestCallbackHandlerKeepsSlotForMatchingState(t *testing.T) {
	callbacks := make(chan url.Values, 1)
	handler := callbackHandler(callbacks, "real-state", log.New(io.Discard, "", 0))

	forged := httptest.NewRecorder()
	handler.ServeHTTP(forged, httptest.NewRequest(http.MethodGet, "/?error=x&state=forged", nil))
	if forged.Code != http.StatusBadRequest {
		t.Fatalf("forged state: got status %d, want %d", forged.Code, http.StatusBadRequest)
	}

	genuine := httptest.NewRecorder()
	handler.ServeHTTP(genuine, httptest.NewRequest(http.MethodGet, "/?code=abc&state=real-state", nil))
	if genuine.Code != http.StatusOK {
		t.Fatalf("real redirect: got status %d, want %d", genuine.Code, http.StatusOK)
	}
	select {
	case query := <-callbacks:
		if got := query.Get("code"); got != "abc" {
			t.Fatalf("got code %q, want %q", got, "abc")
		}
	default:
		t.Fatal("the real redirect did not reach the callback slot")
	}
}

func TestCheckOutputPath(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	ctx := context.Background()
	repository := t.TempDir()
	gitInit := exec.Command("git", "init", "-q")
	gitInit.Dir = repository
	if output, err := gitInit.CombinedOutput(); err != nil {
		t.Fatalf("git init: %v: %s", err, output)
	}
	if err := os.WriteFile(filepath.Join(repository, ".gitignore"), []byte("ignored.json\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name    string
		path    string
		wantErr string
	}{
		{"outside a repository is allowed", filepath.Join(t.TempDir(), "credential.json"), ""},
		{"ignored path in a work tree is allowed", filepath.Join(repository, "ignored.json"), ""},
		{"unignored path in a work tree is refused", filepath.Join(repository, "credential.json"), "is not ignored"},
		{"existing file is refused", filepath.Join(repository, ".gitignore"), "already exists"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := checkOutputPath(ctx, test.path)
			if test.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("got error %v, want one containing %q", err, test.wantErr)
			}
		})
	}
}
