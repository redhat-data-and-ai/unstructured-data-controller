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

func TestStoredExtension(t *testing.T) {
	tests := []struct {
		name     string
		mimeType string
		want     string
	}{
		{"a Sheet", sheetsMimeType, ".xlsx"},
		{"an uploaded .xls", "application/vnd.ms-excel", ".xlsx"},
		{"an uploaded .ods", "application/vnd.oasis.opendocument.spreadsheet", ".xlsx"},
		{"a Doc", "application/vnd.google-apps.document", ".pdf"},
		{"a Form", "application/vnd.google-apps.form", ".pdf"},
		{"an uploaded .docx keeps its own", "application/vnd.openxmlformats-officedocument.wordprocessingml.document", ""},
		{"an uploaded text file", "text/plain", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := StoredExtension(tt.mimeType); got != tt.want {
				t.Errorf("StoredExtension = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestExported(t *testing.T) {
	tests := []struct {
		name     string
		mimeType string
		want     bool
	}{
		{"a Doc", "application/vnd.google-apps.document", true},
		{"a Sheet", sheetsMimeType, true},
		{"an uploaded .docx", "application/vnd.openxmlformats-officedocument.wordprocessingml.document", true},
		{"an uploaded .ods", "application/vnd.oasis.opendocument.spreadsheet", true},
		{"an uploaded PDF", "application/pdf", false},
		{"an uploaded CSV, which the editors do not export", "text/csv", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Exported(tt.mimeType); got != tt.want {
				t.Errorf("Exported = %v, want %v", got, tt.want)
			}
		})
	}
}

// exportFileID is the one file exportServer knows.
const exportFileID = "f1"

// exportServer stands in for Drive and the Docs export endpoints. It serves
// files.get for exportFileID as mimeType and Drive's importFormats, unless
// failAbout is set, and records the export URLs it is asked for.
type exportServer struct {
	t         *testing.T
	mu        sync.Mutex
	mimeType  string
	failAbout bool
	exports   []string
}

const importFormatsResponse = `{"importFormats":{` +
	`"application/vnd.oasis.opendocument.spreadsheet":["application/vnd.google-apps.spreadsheet"]}}`

func (s *exportServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var body string
	switch r.URL.Path {
	case "/about":
		if s.failAbout {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		body = importFormatsResponse
	case "/files/" + exportFileID:
		body = fmt.Sprintf(`{"id":%q,"name":"budget","mimeType":%q}`, exportFileID, s.mimeType)
	default:
		http.NotFound(w, r)
		return
	}
	if _, err := w.Write([]byte(body)); err != nil {
		s.t.Errorf("writing response: %v", err)
	}
}

// RoundTrip answers the export requests, which go to docs.google.com.
func (s *exportServer) RoundTrip(r *http.Request) (*http.Response, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.exports = append(s.exports, r.URL.String())
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{},
		Body:       io.NopCloser(strings.NewReader("exported")),
		Request:    r,
	}, nil
}

func newExportClient(t *testing.T, server *exportServer) *Client {
	t.Helper()
	httpServer := httptest.NewServer(server)
	t.Cleanup(httpServer.Close)
	service, err := drive.NewService(context.Background(),
		option.WithEndpoint(httpServer.URL+"/"), option.WithHTTPClient(httpServer.Client()))
	if err != nil {
		t.Fatalf("building Drive service: %v", err)
	}
	return &Client{driveService: service, httpClient: &http.Client{Transport: server}}
}

func TestDownloadFileExportsSpreadsheetsAsXLSX(t *testing.T) {
	tests := []struct {
		name     string
		mimeType string
		wantURL  string
	}{
		{"a Sheet", sheetsMimeType, "https://docs.google.com/spreadsheets/d/f1/export?format=xlsx"},
		{
			"an uploaded .ods", "application/vnd.oasis.opendocument.spreadsheet",
			"https://docs.google.com/spreadsheets/d/f1/export?format=xlsx",
		},
		{
			"a Doc stays PDF", "application/vnd.google-apps.document",
			"https://docs.google.com/document/d/f1/export?format=pdf",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := &exportServer{t: t, mimeType: tt.mimeType}
			client := newExportClient(t, server)

			body, err := client.DownloadFile(context.Background(), exportFileID, 0)
			if err != nil {
				t.Fatalf("DownloadFile: %v", err)
			}
			if err := body.Close(); err != nil {
				t.Errorf("closing body: %v", err)
			}

			if !slices.Equal(server.exports, []string{tt.wantURL}) {
				t.Errorf("exports = %v, want [%s]", server.exports, tt.wantURL)
			}
			// The crawler names the stored file from StoredExtension, so it
			// must agree with what was exported.
			extension := StoredExtension(tt.mimeType)
			if strings.HasSuffix(tt.wantURL, "format=xlsx") != (extension == ".xlsx") {
				t.Errorf("StoredExtension = %q disagrees with export %s", extension, tt.wantURL)
			}
		})
	}
}

// The crawler has already named an uploaded spreadsheet .xlsx, so a failed
// importFormats lookup must not fall back to its original bytes.
func TestDownloadFileExportsAnUploadedSpreadsheetWhenImportFormatsFails(t *testing.T) {
	server := &exportServer{t: t, mimeType: "application/vnd.oasis.opendocument.spreadsheet", failAbout: true}
	client := newExportClient(t, server)

	body, err := client.DownloadFile(context.Background(), exportFileID, 0)
	if err != nil {
		t.Fatalf("DownloadFile: %v", err)
	}
	if err := body.Close(); err != nil {
		t.Errorf("closing body: %v", err)
	}

	want := []string{"https://docs.google.com/spreadsheets/d/f1/export?format=xlsx"}
	if !slices.Equal(server.exports, want) {
		t.Errorf("exports = %v, want %v", server.exports, want)
	}
}
