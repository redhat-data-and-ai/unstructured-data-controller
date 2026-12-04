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

	drive "google.golang.org/api/drive/v3"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
)

const (
	firstPermissionsPage = `{"nextPageToken":"page-2",` +
		`"permissions":[{"type":"user","role":"reader","emailAddress":"a@example.com"}]}`
	secondPermissionsPage = `{"permissions":[{"type":"group","role":"reader","emailAddress":"team@example.com"}]}`
	forbiddenResponse     = `{"error":{"code":403,"errors":[{"reason":"insufficientFilePermissions"}]}}`
)

// permissionsServer serves permissions.list for one file, answering each page
// token with the status and body in pages, and records the tokens it was sent.
type permissionsServer struct {
	t      *testing.T
	pages  map[string]permissionsPage
	mu     sync.Mutex
	tokens []string
}

type permissionsPage struct {
	status int
	body   string
}

func (s *permissionsServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	if r.URL.Path != "/files/file-id/permissions" || query.Get("supportsAllDrives") != "true" ||
		query.Get("pageSize") != "100" {
		s.t.Errorf("unexpected request %s", r.URL)
	}
	token := query.Get("pageToken")
	s.mu.Lock()
	s.tokens = append(s.tokens, token)
	s.mu.Unlock()

	page, ok := s.pages[token]
	if !ok {
		s.t.Errorf("unexpected page token %q", token)
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(page.status)
	if _, err := w.Write([]byte(page.body)); err != nil {
		s.t.Errorf("writing response: %v", err)
	}
}

func newPermissionsClient(t *testing.T, server *permissionsServer) *Client {
	t.Helper()
	httpServer := httptest.NewServer(server)
	t.Cleanup(httpServer.Close)
	service, err := drive.NewService(context.Background(),
		option.WithEndpoint(httpServer.URL+"/"), option.WithHTTPClient(httpServer.Client()))
	if err != nil {
		t.Fatalf("building Drive service: %v", err)
	}
	return &Client{driveService: service}
}

// A Shared Drive file returns at most 100 permissions a page, so reading only
// the first page would quietly leave readers out of the ACL.
func TestGetFilePermissionsReadsEveryPage(t *testing.T) {
	server := &permissionsServer{t: t, pages: map[string]permissionsPage{
		"":       {status: http.StatusOK, body: firstPermissionsPage},
		"page-2": {status: http.StatusOK, body: secondPermissionsPage},
	}}
	client := newPermissionsClient(t, server)

	permissions, err := client.GetFilePermissions(context.Background(), "file-id", 0)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	emails := make([]string, 0, len(permissions))
	for _, permission := range permissions {
		emails = append(emails, permission.EmailAddress)
	}
	if want := []string{"a@example.com", "team@example.com"}; !slices.Equal(emails, want) {
		t.Errorf("permissions = %v, want %v", emails, want)
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	if want := []string{"", "page-2"}; !slices.Equal(server.tokens, want) {
		t.Errorf("page tokens sent = %q, want %q", server.tokens, want)
	}
}

// Half an ACL is wrong, not partly right: a failed page fails the call.
func TestGetFilePermissionsFailsWhenALaterPageFails(t *testing.T) {
	server := &permissionsServer{t: t, pages: map[string]permissionsPage{
		"":       {status: http.StatusOK, body: firstPermissionsPage},
		"page-2": {status: http.StatusForbidden, body: forbiddenResponse},
	}}
	client := newPermissionsClient(t, server)

	permissions, err := client.GetFilePermissions(context.Background(), "file-id", 0)

	var apiErr *googleapi.Error
	if !errors.As(err, &apiErr) || apiErr.Code != http.StatusForbidden {
		t.Fatalf("GetFilePermissions() = %v, %v; want the later page's 403", permissions, err)
	}
	if want := "failed to get permissions for file file-id"; !strings.Contains(err.Error(), want) {
		t.Errorf("GetFilePermissions() error = %v, want it to contain %q", err, want)
	}
	if permissions != nil {
		t.Errorf("GetFilePermissions() returned %d permissions alongside the error", len(permissions))
	}
}
