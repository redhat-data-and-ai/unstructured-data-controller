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
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"google.golang.org/api/drive/v3"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
)

// permissionsPage is the canned response for one pageToken value.
type permissionsPage struct {
	status int
	body   string
}

func TestGetFilePermissionsPagination(t *testing.T) {
	const fileID = "file-1"

	tests := []struct {
		name string
		// pages is keyed by the pageToken the request carries; "" is the first page.
		pages         map[string]permissionsPage
		wantEmails    []string
		wantTokens    []string
		wantErrSubstr string
		wantErrCode   int
	}{
		{
			name: "single page returns its permissions",
			pages: map[string]permissionsPage{
				"": {http.StatusOK, `{"permissions":[
					{"type":"user","role":"reader","emailAddress":"a@example.com"},
					{"type":"user","role":"writer","emailAddress":"b@example.com"}]}`},
			},
			wantEmails: []string{"a@example.com", "b@example.com"},
			wantTokens: []string{""},
		},
		{
			name: "multiple pages are followed and concatenated",
			pages: map[string]permissionsPage{
				"": {http.StatusOK, `{"nextPageToken":"p2","permissions":[
					{"type":"user","role":"reader","emailAddress":"a@example.com"}]}`},
				"p2": {http.StatusOK, `{"nextPageToken":"p3","permissions":[
					{"type":"user","role":"reader","emailAddress":"b@example.com"}]}`},
				"p3": {http.StatusOK, `{"permissions":[
					{"type":"user","role":"reader","emailAddress":"c@example.com"}]}`},
			},
			wantEmails: []string{"a@example.com", "b@example.com", "c@example.com"},
			wantTokens: []string{"", "p2", "p3"},
		},
		{
			name: "error on a later page is returned wrapped",
			pages: map[string]permissionsPage{
				"": {http.StatusOK, `{"nextPageToken":"p2","permissions":[
					{"type":"user","role":"reader","emailAddress":"a@example.com"}]}`},
				"p2": {http.StatusNotFound, `{"error":{"code":404,"message":"File not found"}}`},
			},
			wantTokens:    []string{"", "p2"},
			wantErrSubstr: "failed to get permissions for file " + fileID,
			wantErrCode:   http.StatusNotFound,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var (
				mu        sync.Mutex
				gotTokens []string
			)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				query := r.URL.Query()
				if r.URL.Path != "/files/"+fileID+"/permissions" {
					t.Errorf("unexpected path %q", r.URL.Path)
				}
				if got := query.Get("pageSize"); got != "100" {
					t.Errorf("pageSize = %q, want 100", got)
				}
				if got := query.Get("supportsAllDrives"); got != "true" {
					t.Errorf("supportsAllDrives = %q, want true", got)
				}
				if got := query.Get("fields"); !strings.Contains(got, "nextPageToken") {
					t.Errorf("fields = %q, want it to request nextPageToken", got)
				}

				token := query.Get("pageToken")
				mu.Lock()
				gotTokens = append(gotTokens, token)
				mu.Unlock()

				page, ok := tt.pages[token]
				if !ok {
					t.Errorf("unexpected pageToken %q", token)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(page.status)
				if _, err := w.Write([]byte(page.body)); err != nil {
					t.Errorf("writing response: %v", err)
				}
			}))
			defer server.Close()

			driveService, err := drive.NewService(context.Background(),
				option.WithEndpoint(server.URL+"/"),
				option.WithHTTPClient(server.Client()),
				option.WithoutAuthentication(),
			)
			if err != nil {
				t.Fatalf("creating drive service: %v", err)
			}
			client := &Client{driveService: driveService}

			permissions, err := client.GetFilePermissions(context.Background(), fileID, 0)

			if !slices.Equal(gotTokens, tt.wantTokens) {
				t.Errorf("page tokens sent = %q, want %q", gotTokens, tt.wantTokens)
			}

			if tt.wantErrSubstr != "" {
				if err == nil {
					t.Fatalf("expected error containing %q, got nil", tt.wantErrSubstr)
				}
				if !strings.Contains(err.Error(), tt.wantErrSubstr) {
					t.Errorf("error = %q, want it to contain %q", err, tt.wantErrSubstr)
				}
				var apiErr *googleapi.Error
				if !errors.As(err, &apiErr) || apiErr.Code != tt.wantErrCode {
					t.Errorf("error = %v, want wrapped googleapi.Error with code %d", err, tt.wantErrCode)
				}
				if permissions != nil {
					t.Errorf("permissions = %v, want nil on error", permissions)
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			gotEmails := make([]string, 0, len(permissions))
			for _, permission := range permissions {
				gotEmails = append(gotEmails, permission.EmailAddress)
			}
			if !slices.Equal(gotEmails, tt.wantEmails) {
				t.Errorf("permission emails = %q, want %q", gotEmails, tt.wantEmails)
			}
		})
	}
}
