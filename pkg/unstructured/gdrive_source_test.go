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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/api/googleapi"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive/google"
)

const testOutputDir = "pipelines/p/stages/crawl/"

// fakeDriveClient answers crawls, downloads and permission lookups from maps.
type fakeDriveClient struct {
	mu             sync.Mutex
	crawls         map[string]*gdrive.CrawlResult
	crawlErrs      map[string]error
	content        map[string][]byte
	downloadErrs   map[string]error
	permissions    map[string][]gdrive.Permission
	permissionErrs map[string]error
	downloads      []string
	// onDownload, when set, runs as each download starts.
	onDownload func()
}

func newFakeDriveClient() *fakeDriveClient {
	return &fakeDriveClient{
		crawls:         map[string]*gdrive.CrawlResult{},
		crawlErrs:      map[string]error{},
		content:        map[string][]byte{},
		downloadErrs:   map[string]error{},
		permissions:    map[string][]gdrive.Permission{},
		permissionErrs: map[string]error{},
	}
}

func (f *fakeDriveClient) CrawlFolder(
	_ context.Context, rootFolderID string, _ []string, _ int,
) (*gdrive.CrawlResult, error) {
	if err := f.crawlErrs[rootFolderID]; err != nil {
		return nil, err
	}
	return f.crawls[rootFolderID], nil
}

func (f *fakeDriveClient) DownloadFile(_ context.Context, fileID string, _ int) (io.ReadCloser, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.onDownload != nil {
		f.onDownload()
	}
	f.downloads = append(f.downloads, fileID)
	if err := f.downloadErrs[fileID]; err != nil {
		return nil, err
	}
	return io.NopCloser(bytes.NewReader(f.content[fileID])), nil
}

func (f *fakeDriveClient) GetFilePermissions(
	_ context.Context, fileID string, _ int,
) ([]gdrive.Permission, []string, error) {
	if err := f.permissionErrs[fileID]; err != nil {
		return nil, nil, err
	}
	permissions, ok := f.permissions[fileID]
	if !ok {
		permissions = []gdrive.Permission{{Type: "user", Role: "reader", UID: "owner-of-" + fileID}}
	}
	return permissions, nil, nil
}

func (*fakeDriveClient) Close() {}

func (f *fakeDriveClient) downloadCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.downloads)
}

// memStore is an in-memory objectStore.
type memStore struct {
	mu       sync.Mutex
	files    map[string][]byte
	storeErr error
	// failPrefix limits storeErr to paths under it, when set.
	failPrefix string
	stores     int
	// onStore, when set, runs as each path is stored.
	onStore func(filePath string)
}

func newMemStore() *memStore { return &memStore{files: map[string][]byte{}} }

func (m *memStore) Store(_ context.Context, filePath string, data []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.onStore != nil {
		m.onStore(filePath)
	}
	if m.storeErr != nil && strings.HasPrefix(filePath, m.failPrefix) {
		return m.storeErr
	}
	m.files[filePath] = slices.Clone(data)
	m.stores++
	return nil
}

func (m *memStore) Retrieve(_ context.Context, filePath string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	data, ok := m.files[filePath]
	if !ok {
		return nil, fmt.Errorf("file does not exist: %s", filePath)
	}
	return slices.Clone(data), nil
}

func (m *memStore) Exists(_ context.Context, filePath string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.files[filePath]
	return ok, nil
}

func (m *memStore) ListFilesInPath(_ context.Context, prefix string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var paths []string
	for filePath := range m.files {
		if strings.HasPrefix(filePath, prefix) {
			paths = append(paths, filePath)
		}
	}
	slices.Sort(paths)
	return paths, nil
}

func (m *memStore) storeCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.stores
}

// testClock hands out a time and then moves on by step, so each sync in a
// test is one crawl interval after the last unless a test says otherwise.
type testClock struct {
	now  time.Time
	step time.Duration
}

func (tc *testClock) Now() time.Time {
	current := tc.now
	tc.now = tc.now.Add(tc.step)
	return current
}

func newClock() *testClock {
	return &testClock{now: time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC), step: missedCrawlInterval}
}

func newTestSource(client *fakeDriveClient, fakeClock *testClock, rootIDs ...string) *GDriveSource {
	if len(rootIDs) == 0 {
		rootIDs = []string{"root"}
	}
	return &GDriveSource{
		GDriveClient:        client,
		FolderIDs:           rootIDs,
		ConcurrentFolders:   2,
		ConcurrentDownloads: 4,
		OutputDir:           testOutputDir,
		now:                 fakeClock.Now,
	}
}

func rootRecord(rootID string) gdrive.CrawlRecord {
	return gdrive.CrawlRecord{
		Kind: gdrive.KindFolder, FileID: rootID, FileName: "Root",
		MimeType: "application/vnd.google-apps.folder", RootFolderID: rootID, Status: gdrive.StatusSuccessful,
	}
}

func fileRecord(id, name, mimeType, modified string) gdrive.CrawlRecord {
	return gdrive.CrawlRecord{
		Kind: gdrive.KindFile, FileID: id, FileName: name, MimeType: mimeType, UpdatedAt: modified,
		RootFolderID: "root", ParentFolderID: "root", ParentFolderName: "Root", Status: gdrive.StatusSuccessful,
	}
}

func crawlOf(records ...gdrive.CrawlRecord) *gdrive.CrawlResult {
	return &gdrive.CrawlResult{Records: records}
}

func runSync(t *testing.T, source *GDriveSource, store *memStore) []RawFileMetadata {
	t.Helper()
	stored, err := source.sync(context.Background(), store)
	if err != nil {
		t.Fatalf("sync returned %v", err)
	}
	return stored
}

func readRecord(t *testing.T, store *memStore, name string) DriveItemRecord {
	t.Helper()
	data, ok := store.files[testOutputDir+name]
	if !ok {
		t.Fatalf("no record at %s", name)
	}
	var record DriveItemRecord
	if err := json.Unmarshal(data, &record); err != nil {
		t.Fatalf("parsing %s: %v", name, err)
	}
	return record
}

func permissionsOf(store *memStore, fileID string) string {
	return string(store.files[testOutputDir+"permissions/"+fileID+".json"])
}

const (
	t1 = "2026-01-01T00:00:00Z"
	t2 = "2026-02-01T00:00:00Z"
)

func TestGDriveSyncWritesARecordPerItem(t *testing.T) {
	client := newFakeDriveClient()
	client.content["doc1"] = []byte("pdf bytes")
	client.content["gdoc"] = []byte("exported pdf")
	client.crawls["root"] = crawlOf(
		rootRecord("root"),
		fileRecord("doc1", "Report.pdf", "application/pdf", t1),
		fileRecord("gdoc", "Plan", "application/vnd.google-apps.document", t1),
		gdrive.CrawlRecord{
			Kind: gdrive.KindFolder, FileID: "sub", FileName: "Sub", RootFolderID: "root",
			ParentFolderID: "root", Status: gdrive.StatusSuccessful,
		},
		gdrive.CrawlRecord{
			Kind: gdrive.KindShortcut, FileID: "link1", FileName: "Budget", ShortcutTargetID: "hidden1",
			RootFolderID: "root", ParentFolderID: "root", ParentFolderName: "Root",
			Status: gdrive.StatusInaccessible, Reason: gdrive.ReasonTargetDenied,
		},
	)
	store := newMemStore()
	source := newTestSource(client, newClock())

	stored := runSync(t, source, store)

	if len(stored) != 2 {
		t.Errorf("stored %d files, want the 2 with content", len(stored))
	}

	doc := readRecord(t, store, "doc1.pdf.json")
	want := DriveItemRecord{
		RawFileMetadata: RawFileMetadata{
			FilePath: testOutputDir + "doc1.pdf", UID: "doc1:" + t1,
			FileName: "Report.pdf", FileURL: "https://drive.google.com/open?id=doc1", SourceType: "googleDrive",
		},
		Kind: gdrive.KindFile, Status: gdrive.StatusSuccessful, MimeType: "application/pdf", ModifiedTime: t1,
		RootFolderID: "root", ParentFolderID: "root", ParentFolderName: "Root",
	}
	if doc != want {
		t.Errorf("file record = %+v\nwant %+v", doc, want)
	}
	if string(store.files[testOutputDir+"gdoc.pdf"]) != "exported pdf" {
		t.Error("a Workspace file must be stored as PDF")
	}

	link := readRecord(t, store, "link1.shortcut.json")
	if link.Status != gdrive.StatusInaccessible ||
		link.Error != "inaccessible: shortcut target is not shared with the service account" ||
		link.ShortcutTargetID != "hidden1" || link.FilePath != "" || link.FileName != "Budget" {
		t.Errorf("shortcut record = %+v", link)
	}
	if readRecord(t, store, "sub.folder.json").Kind != gdrive.KindFolder {
		t.Error("a folder must get a folder record")
	}
	if readRecord(t, store, "root.folder.json").Status != gdrive.StatusSuccessful {
		t.Error("the root must get a record")
	}

	for _, id := range []string{"root", "doc1", "gdoc", "sub", "link1"} {
		if !strings.Contains(permissionsOf(store, id), "owner-of-"+id) {
			t.Errorf("permissions for %s = %q", id, permissionsOf(store, id))
		}
	}

	// The document processor must see only real content, not the records.
	listing, err := store.ListFilesInPath(context.Background(), testOutputDir)
	if err != nil {
		t.Fatalf("listing the store: %v", err)
	}
	raw := FilterRawFilePaths(listing)
	slices.Sort(raw)
	if !slices.Equal(raw, []string{testOutputDir + "doc1.pdf", testOutputDir + "gdoc.pdf"}) {
		t.Errorf("FilterRawFilePaths = %v", raw)
	}

	// Existing readers decode the record as plain RawFileMetadata.
	var legacy RawFileMetadata
	if err := json.Unmarshal(store.files[testOutputDir+"doc1.pdf.json"], &legacy); err != nil ||
		legacy.UID != "doc1:"+t1 || legacy.FilePath != testOutputDir+"doc1.pdf" {
		t.Errorf("sidecar read as RawFileMetadata = %+v, %v", legacy, err)
	}

	if source.MetadataWritten != 10 {
		t.Errorf("MetadataWritten = %d, want 5 records and 5 permission files", source.MetadataWritten)
	}
}

func TestGDriveSyncRewritesNothingWhenNothingChanged(t *testing.T) {
	client := newFakeDriveClient()
	client.crawls["root"] = crawlOf(rootRecord("root"), fileRecord("doc1", "Report.pdf", "application/pdf", t1))
	store := newMemStore()
	source := newTestSource(client, newClock())
	runSync(t, source, store)
	storesAfterFirst := store.storeCount()

	stored := runSync(t, source, store)

	if source.MetadataWritten != 0 || store.storeCount() != storesAfterFirst {
		t.Errorf("a repeat crawl wrote %d files", store.storeCount()-storesAfterFirst)
	}
	if client.downloadCount() != 1 {
		t.Errorf("downloads = %d, want the unchanged file fetched once", client.downloadCount())
	}
	if len(stored) != 1 {
		t.Errorf("stored = %d, want the unchanged file still reported", len(stored))
	}
}

func TestGDriveSyncRecordsPerFileFailuresWithoutFailingTheSync(t *testing.T) {
	tests := []struct {
		name          string
		record        gdrive.CrawlRecord
		downloadErr   error
		wantStatus    string
		wantError     string
		wantDownloads int
	}{
		{
			name:          "an outage is an error to retry",
			record:        fileRecord("doc1", "a.pdf", "application/pdf", t1),
			downloadErr:   &googleapi.Error{Code: http.StatusServiceUnavailable},
			wantStatus:    gdrive.StatusError,
			wantError:     "error: file could not be downloaded, will retry",
			wantDownloads: 2,
		},
		{
			name:   "a download restriction is inaccessible",
			record: fileRecord("doc1", "a.pdf", "application/pdf", t1),
			downloadErr: &googleapi.Error{
				Code: http.StatusForbidden, Errors: []googleapi.ErrorItem{{Reason: "cannotDownloadFile"}},
			},
			wantStatus:    gdrive.StatusInaccessible,
			wantError:     "inaccessible: the service account is not allowed to download this file",
			wantDownloads: 2,
		},
		{
			name:          "a type Drive cannot export is skipped",
			record:        fileRecord("doc1", "a.pdf", "application/pdf", t1),
			downloadErr:   fmt.Errorf("%w: form", google.ErrNotDownloadable),
			wantStatus:    gdrive.StatusSkipped,
			wantError:     "skipped: file type cannot be downloaded",
			wantDownloads: 2,
		},
		{
			name:       "a form is skipped without a download attempt",
			record:     fileRecord("doc1", "Survey", "application/vnd.google-apps.form", t1),
			wantStatus: gdrive.StatusSkipped,
			wantError:  "skipped: file type cannot be downloaded",
		},
		{
			name: "an oversized file is skipped without a download attempt",
			record: func() gdrive.CrawlRecord {
				oversized := fileRecord("doc1", "huge.pdf", "application/pdf", t1)
				oversized.FileSize = maxFileSize + 1
				return oversized
			}(),
			wantStatus: gdrive.StatusSkipped,
			wantError:  "skipped: file is larger than the 128 MB limit",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := newFakeDriveClient()
			client.crawls["root"] = crawlOf(rootRecord("root"), tt.record)
			if tt.downloadErr != nil {
				client.downloadErrs["doc1"] = tt.downloadErr
			}
			store := newMemStore()
			source := newTestSource(client, newClock())

			stored := runSync(t, source, store)
			runSync(t, source, store)

			if len(stored) != 0 {
				t.Errorf("stored = %v, want nothing", stored)
			}
			recordName := strings.TrimPrefix(driveRecordPath(testOutputDir, tt.record), testOutputDir)
			record := readRecord(t, store, recordName)
			if record.Status != tt.wantStatus || record.Error != tt.wantError {
				t.Errorf("record = {%q, %q}, want {%q, %q}", record.Status, record.Error, tt.wantStatus, tt.wantError)
			}
			if record.FilePath != "" || record.UID != "" {
				t.Errorf("a record with no stored content must not point at any: %+v", record.RawFileMetadata)
			}
			if got := client.downloadCount(); got != tt.wantDownloads {
				t.Errorf("downloads over two crawls = %d, want %d", got, tt.wantDownloads)
			}
			if len(FilterRawFilePaths(slices.Collect(maps.Keys(store.files)))) != 0 {
				t.Error("a record without content must not become a document processor input")
			}
		})
	}
}

func TestGDriveSyncKeepsTheOldCopyWhenAnUpdateFails(t *testing.T) {
	client := newFakeDriveClient()
	client.content["doc1"] = []byte("v1")
	client.crawls["root"] = crawlOf(rootRecord("root"), fileRecord("doc1", "a.pdf", "application/pdf", t1))
	store := newMemStore()
	source := newTestSource(client, newClock())
	runSync(t, source, store)

	client.crawls["root"] = crawlOf(rootRecord("root"), fileRecord("doc1", "a.pdf", "application/pdf", t2))
	client.downloadErrs["doc1"] = &googleapi.Error{Code: http.StatusInternalServerError}
	runSync(t, source, store)

	record := readRecord(t, store, "doc1.pdf.json")
	if record.UID != "doc1:"+t1 || record.FilePath != testOutputDir+"doc1.pdf" || record.Status != gdrive.StatusError {
		t.Errorf("after a failed update the record = %+v, want the old uid kept so the next crawl retries", record)
	}

	delete(client.downloadErrs, "doc1")
	client.content["doc1"] = []byte("v2")
	runSync(t, source, store)

	record = readRecord(t, store, "doc1.pdf.json")
	if record.UID != "doc1:"+t2 || record.Status != gdrive.StatusSuccessful {
		t.Errorf("after the retry the record = %+v", record)
	}
	if string(store.files[testOutputDir+"doc1.pdf"]) != "v2" {
		t.Error("the retry must store the new content")
	}
}

func TestGDriveSyncKeepsThePreviousPermissionsWhenTheyCannotBeRead(t *testing.T) {
	client := newFakeDriveClient()
	client.crawls["root"] = crawlOf(rootRecord("root"), fileRecord("doc1", "a.pdf", "application/pdf", t1))
	store := newMemStore()
	source := newTestSource(client, newClock())
	runSync(t, source, store)
	before := permissionsOf(store, "doc1")

	client.permissionErrs["doc1"] = &googleapi.Error{Code: http.StatusServiceUnavailable}
	runSync(t, source, store)

	if permissionsOf(store, "doc1") != before {
		t.Error("unreadable permissions must leave the previous ones in place")
	}
	record := readRecord(t, store, "doc1.pdf.json")
	if record.Status != gdrive.StatusError || record.Error != "error: permissions could not be read, will retry" {
		t.Errorf("record = {%q, %q}", record.Status, record.Error)
	}
	if record.FilePath == "" {
		t.Error("the stored content must stay referenced")
	}
}

func TestGDriveSyncNewFileWithUnreadablePermissionsHasNoPermissionsFile(t *testing.T) {
	client := newFakeDriveClient()
	client.crawls["root"] = crawlOf(rootRecord("root"), fileRecord("doc1", "a.pdf", "application/pdf", t1))
	client.permissionErrs["doc1"] = &googleapi.Error{Code: http.StatusForbidden}
	store := newMemStore()

	runSync(t, newTestSource(client, newClock()), store)

	if _, ok := store.files[testOutputDir+"permissions/doc1.json"]; ok {
		t.Error("no permissions file may be invented when Drive gave none")
	}
}

func TestGDriveSyncSoftDeletesAfterThreeMissedCrawls(t *testing.T) {
	client := newFakeDriveClient()
	client.content["doc1"] = []byte("pdf")
	sub := gdrive.CrawlRecord{
		Kind: gdrive.KindFolder, FileID: "sub", FileName: "Sub", RootFolderID: "root", Status: gdrive.StatusSuccessful,
	}
	client.crawls["root"] = crawlOf(rootRecord("root"), fileRecord("doc1", "a.pdf", "application/pdf", t1), sub)
	store := newMemStore()
	source := newTestSource(client, newClock())
	runSync(t, source, store)
	permissionsBefore := permissionsOf(store, "doc1")

	client.crawls["root"] = crawlOf(rootRecord("root"))
	// The policy is three misses: the first two keep access.
	for crawlNo := 1; crawlNo <= 2; crawlNo++ {
		runSync(t, source, store)
		record := readRecord(t, store, "doc1.pdf.json")
		if record.Status != gdrive.StatusSuccessful || record.MissedCrawls != crawlNo {
			t.Fatalf("after %d missed crawls the record = {%q, missed %d}", crawlNo, record.Status, record.MissedCrawls)
		}
		if record.FirstMissingAt != "2026-03-01T00:02:00Z" {
			t.Errorf("FirstMissingAt = %q", record.FirstMissingAt)
		}
		if permissionsOf(store, "doc1") != permissionsBefore {
			t.Fatal("permissions must not change before the item is marked deleted")
		}
	}

	runSync(t, source, store)

	for _, name := range []string{"doc1.pdf.json", "sub.folder.json"} {
		record := readRecord(t, store, name)
		if record.Status != DriveStatusDeleted || record.Error != "deleted: no longer found in the source" {
			t.Errorf("%s = {%q, %q}, want deleted", name, record.Status, record.Error)
		}
	}
	if permissionsOf(store, "doc1") != "[]" || permissionsOf(store, "sub") != "[]" {
		t.Error("a deleted item's permissions must deny everyone")
	}
	if string(store.files[testOutputDir+"doc1.pdf"]) != "pdf" {
		t.Error("soft delete must keep the content")
	}

	runSync(t, source, store)
	if source.MetadataWritten != 0 {
		t.Errorf("a settled deleted record was rewritten %d times", source.MetadataWritten)
	}
}

func TestGDriveSyncRestoresAnItemThatComesBack(t *testing.T) {
	client := newFakeDriveClient()
	client.content["doc1"] = []byte("pdf")
	present := crawlOf(rootRecord("root"), fileRecord("doc1", "a.pdf", "application/pdf", t1))
	client.crawls["root"] = present
	store := newMemStore()
	source := newTestSource(client, newClock())
	runSync(t, source, store)
	permissionsBefore := permissionsOf(store, "doc1")

	client.crawls["root"] = crawlOf(rootRecord("root"))
	for range missedCrawlLimit {
		runSync(t, source, store)
	}
	if readRecord(t, store, "doc1.pdf.json").Status != DriveStatusDeleted {
		t.Fatal("setup: the item should be deleted")
	}

	client.crawls["root"] = present
	runSync(t, source, store)

	record := readRecord(t, store, "doc1.pdf.json")
	if record.Status != gdrive.StatusSuccessful || record.MissedCrawls != 0 ||
		record.FirstMissingAt != "" || record.Error != "" {
		t.Errorf("a returning item's record = %+v", record)
	}
	if permissionsOf(store, "doc1") != permissionsBefore {
		t.Error("a returning item's permissions must be restored")
	}
	if client.downloadCount() != 1 {
		t.Errorf("downloads = %d, want the kept copy reused", client.downloadCount())
	}
}

func TestGDriveSyncProtectsItemsWhoseTreeCouldNotBeRead(t *testing.T) {
	tests := []struct {
		name    string
		degrade func(*fakeDriveClient)
		wantErr bool
	}{
		{
			name: "a folder under the root failed to list",
			degrade: func(client *fakeDriveClient) {
				result := crawlOf(rootRecord("root"))
				result.Incomplete = true
				client.crawls["root"] = result
			},
		},
		{
			name: "the root itself failed with an outage",
			degrade: func(client *fakeDriveClient) {
				client.crawlErrs["root"] = &googleapi.Error{Code: http.StatusServiceUnavailable}
			},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := newFakeDriveClient()
			client.crawls["root"] = crawlOf(rootRecord("root"), fileRecord("doc1", "a.pdf", "application/pdf", t1))
			store := newMemStore()
			fakeClock := &testClock{now: time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC), step: time.Hour}
			source := newTestSource(client, fakeClock)
			runSync(t, source, store)
			permissionsBefore := permissionsOf(store, "doc1")

			tt.degrade(client)
			for range 2 * missedCrawlLimit {
				_, err := source.sync(context.Background(), store)
				if (err != nil) != tt.wantErr {
					t.Fatalf("sync error = %v, want error %v", err, tt.wantErr)
				}
			}
			record := readRecord(t, store, "doc1.pdf.json")
			if record.Status != gdrive.StatusSuccessful || record.MissedCrawls != 0 {
				t.Errorf("within 24h the record = {%q, missed %d}, want it untouched", record.Status, record.MissedCrawls)
			}
			if permissionsOf(store, "doc1") != permissionsBefore {
				t.Error("permissions must survive an unreadable tree within 24h")
			}

			fakeClock.now = time.Date(2026, 3, 2, 1, 0, 0, 0, time.UTC)
			if _, err := source.sync(context.Background(), store); (err != nil) != tt.wantErr {
				t.Fatalf("sync error = %v, want error %v", err, tt.wantErr)
			}

			record = readRecord(t, store, "doc1.pdf.json")
			if record.Status != DriveStatusDeleted || permissionsOf(store, "doc1") != "[]" {
				t.Errorf("after 24h the record = {%q}, permissions %q; want deleted and denied",
					record.Status, permissionsOf(store, "doc1"))
			}
		})
	}
}

func TestGDriveSyncDeniedRoot(t *testing.T) {
	client := newFakeDriveClient()
	client.content["doc1"] = []byte("pdf")
	client.crawls["root"] = crawlOf(rootRecord("root"), fileRecord("doc1", "a.pdf", "application/pdf", t1))
	store := newMemStore()
	source := newTestSource(client, newClock())
	runSync(t, source, store)

	client.crawlErrs["root"] = &googleapi.Error{Code: http.StatusNotFound}
	_, err := source.sync(context.Background(), store)

	if !errors.Is(err, errAllRootsFailed) {
		t.Fatalf("sync error = %v, want errAllRootsFailed", err)
	}
	root := readRecord(t, store, "root.folder.json")
	if root.Status != gdrive.StatusInaccessible ||
		root.Error != "inaccessible: folder is not shared with the service account" {
		t.Errorf("root record = {%q, %q}", root.Status, root.Error)
	}
	if root.FileName != "Root" {
		t.Errorf("root name = %q, want the name from before access was lost", root.FileName)
	}
	if permissionsOf(store, "root") != "[]" {
		t.Error("a root Drive refused must be denied to everyone")
	}
	if source.MetadataWritten == 0 {
		t.Error("the refused root's record must count as written, so it is published")
	}

	for range missedCrawlLimit - 1 {
		if _, err := source.sync(context.Background(), store); !errors.Is(err, errAllRootsFailed) {
			t.Fatalf("sync error = %v, want errAllRootsFailed", err)
		}
	}
	record := readRecord(t, store, "doc1.pdf.json")
	if record.Status != gdrive.StatusInaccessible ||
		record.Error != "inaccessible: no longer shared with the service account" {
		t.Errorf("an item under a refused root = {%q, %q}", record.Status, record.Error)
	}
	if permissionsOf(store, "doc1") != "[]" {
		t.Error("an item under a refused root must end up denied to everyone")
	}
}

func TestGDriveSyncRootDeniedFromTheStart(t *testing.T) {
	client := newFakeDriveClient()
	client.crawlErrs["root"] = &googleapi.Error{Code: http.StatusForbidden}
	store := newMemStore()

	_, err := newTestSource(client, newClock()).sync(context.Background(), store)

	if !errors.Is(err, errAllRootsFailed) {
		t.Fatalf("sync error = %v, want errAllRootsFailed", err)
	}
	if readRecord(t, store, "root.folder.json").Status != gdrive.StatusInaccessible {
		t.Error("an unshared root must be reported even on the first crawl")
	}
}

func TestGDriveSyncTargetOfARefusedShortcutBecomesInaccessible(t *testing.T) {
	client := newFakeDriveClient()
	client.content["tgt"] = []byte("pdf")
	shortcut := gdrive.CrawlRecord{
		Kind: gdrive.KindShortcut, FileID: "link1", FileName: "Link", ShortcutTargetID: "tgt",
		RootFolderID: "root", Status: gdrive.StatusSuccessful,
	}
	client.crawls["root"] = crawlOf(rootRecord("root"), shortcut, fileRecord("tgt", "t.pdf", "application/pdf", t1))
	store := newMemStore()
	source := newTestSource(client, newClock())
	runSync(t, source, store)

	shortcut.Status = gdrive.StatusInaccessible
	shortcut.Reason = gdrive.ReasonTargetDenied
	client.crawls["root"] = crawlOf(rootRecord("root"), shortcut)
	runSync(t, source, store)

	if readRecord(t, store, "link1.shortcut.json").Status != gdrive.StatusInaccessible {
		t.Error("the shortcut must show its target is inaccessible on the first crawl")
	}
	for range missedCrawlLimit - 1 {
		runSync(t, source, store)
	}
	target := readRecord(t, store, "tgt.pdf.json")
	if target.Status != gdrive.StatusInaccessible || permissionsOf(store, "tgt") != "[]" {
		t.Errorf("the refused target = {%q}, permissions %q", target.Status, permissionsOf(store, "tgt"))
	}
}

func TestGDriveSyncUpgradesSidecarsFromBeforeRecords(t *testing.T) {
	client := newFakeDriveClient()
	client.crawls["root"] = crawlOf(rootRecord("root"), fileRecord("doc1", "a.pdf", "application/pdf", t1))
	store := newMemStore()
	legacy := func(id, uid string) {
		store.files[testOutputDir+id+".pdf"] = []byte("old content")
		store.files[testOutputDir+id+".pdf.json"] = fmt.Appendf(nil,
			`{"filePath":"%s%s.pdf","uid":"%s"}`, testOutputDir, id, uid)
		store.files[testOutputDir+"permissions/"+id+".json"] = []byte(`[{"type":"user"}]`)
	}
	legacy("doc1", "doc1:"+t1)
	legacy("gone", "gone:"+t1)
	source := newTestSource(client, newClock())

	for range missedCrawlLimit {
		runSync(t, source, store)
	}

	if client.downloadCount() != 0 {
		t.Error("an unchanged file must not be downloaded again just to upgrade its sidecar")
	}
	doc := readRecord(t, store, "doc1.pdf.json")
	if doc.SourceType != "googleDrive" || doc.Status != gdrive.StatusSuccessful {
		t.Errorf("a present file's sidecar = %+v, want it upgraded", doc)
	}
	gone := readRecord(t, store, "gone.pdf.json")
	if gone.Status != DriveStatusDeleted || gone.Kind != gdrive.KindFile || gone.SourceType != "googleDrive" {
		t.Errorf("an absent file's legacy sidecar = %+v, want it marked deleted", gone)
	}
	if gone.UID != "gone:"+t1 || string(store.files[testOutputDir+"gone.pdf"]) != "old content" {
		t.Error("marking a legacy item deleted must keep its content and uid")
	}
}

func TestGDriveSyncLeavesTheContentOfAnUploadedJSONFileAlone(t *testing.T) {
	client := newFakeDriveClient()
	client.crawls["root"] = crawlOf(rootRecord("root"))
	store := newMemStore()
	store.files[testOutputDir+"data.json"] = []byte(`{"some":"user data"}`)
	store.files[testOutputDir+"data.json.json"] = fmt.Appendf(nil,
		`{"filePath":"%sdata.json","uid":"data:t"}`, testOutputDir)
	source := newTestSource(client, newClock())

	for range missedCrawlLimit {
		runSync(t, source, store)
	}

	if string(store.files[testOutputDir+"data.json"]) != `{"some":"user data"}` {
		t.Error("the content of a .json file must never be treated as a record")
	}
	if readRecord(t, store, "data.json.json").Status != DriveStatusDeleted {
		t.Error("its sidecar is the record and must be marked deleted")
	}
}

func TestGDriveSyncReturnsFilestoreFailures(t *testing.T) {
	client := newFakeDriveClient()
	client.crawls["root"] = crawlOf(rootRecord("root"), fileRecord("doc1", "a.pdf", "application/pdf", t1))
	store := newMemStore()
	store.storeErr = errors.New("bucket unavailable")

	_, err := newTestSource(client, newClock()).sync(context.Background(), store)

	if !errors.Is(err, store.storeErr) {
		t.Fatalf("sync error = %v, want the filestore failure", err)
	}
}

func TestGDriveSyncSkipsInvalidIDs(t *testing.T) {
	client := newFakeDriveClient()
	client.crawls["root"] = crawlOf(rootRecord("root"), fileRecord("../escape", "a.pdf", "application/pdf", t1))
	store := newMemStore()

	runSync(t, newTestSource(client, newClock()), store)

	for filePath := range store.files {
		if strings.Contains(filePath, "escape") {
			t.Errorf("an invalid ID reached the filestore as %s", filePath)
		}
	}
	if client.downloadCount() != 0 {
		t.Error("an invalid ID must not be downloaded")
	}
}

func TestGDriveSyncPrefersASuccessfulSightingAcrossRoots(t *testing.T) {
	client := newFakeDriveClient()
	failed := gdrive.CrawlRecord{
		Kind: gdrive.KindFolder, FileID: "shared", RootFolderID: "rootA",
		Status: gdrive.StatusError, Reason: gdrive.ReasonListFailed,
	}
	ok := gdrive.CrawlRecord{
		Kind: gdrive.KindFolder, FileID: "shared", FileName: "Shared", RootFolderID: "rootB",
		Status: gdrive.StatusSuccessful,
	}
	client.crawls["rootA"] = crawlOf(rootRecord("rootA"), failed)
	client.crawls["rootB"] = crawlOf(rootRecord("rootB"), ok)

	// Both orders: the failed sighting must neither replace nor block the
	// successful one.
	for _, roots := range [][]string{{"rootA", "rootB"}, {"rootB", "rootA"}} {
		store := newMemStore()

		runSync(t, newTestSource(client, newClock(), roots...), store)

		record := readRecord(t, store, "shared.folder.json")
		if record.Status != gdrive.StatusSuccessful || record.RootFolderID != "rootB" {
			t.Errorf("roots %v: record = {%q, root %q}, want the successful sighting",
				roots, record.Status, record.RootFolderID)
		}
	}
}

func TestRecordPaths(t *testing.T) {
	tests := []struct {
		name  string
		paths []string
		want  []string
	}{
		{"a file and its sidecar", []string{"x.pdf", "x.pdf.json"}, []string{"x.pdf.json"}},
		{"an uploaded JSON file and its sidecar", []string{"x.json", "x.json.json"}, []string{"x.json.json"}},
		{"a file with no extension", []string{"x", "x.json"}, []string{"x.json"}},
		{"a folder record", []string{"x.folder.json"}, []string{"x.folder.json"}},
		{"content with no record", []string{"x.pdf"}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := recordPaths(tt.paths); !slices.Equal(got, tt.want) {
				t.Errorf("recordPaths(%v) = %v, want %v", tt.paths, got, tt.want)
			}
		})
	}
}

// Records with no content need a second dot, both so downstream readers
// selecting *.*.json find them and so the file ID still parses back out.
func TestDriveRecordPath(t *testing.T) {
	tests := []struct {
		name   string
		record gdrive.CrawlRecord
		want   string
	}{
		{"an uploaded file", gdrive.CrawlRecord{Kind: gdrive.KindFile, FileID: "f", FileName: "a.docx"}, "f.docx.json"},
		{
			"a Workspace file",
			gdrive.CrawlRecord{
				Kind: gdrive.KindFile, FileID: "f", FileName: "Plan", MimeType: "application/vnd.google-apps.document",
			},
			"f.pdf.json",
		},
		{
			"a Sheet",
			gdrive.CrawlRecord{Kind: gdrive.KindFile, FileID: "f", FileName: "Budget", MimeType: sheetMimeType},
			"f.xlsx.json",
		},
		{
			"an uploaded .ods, exported as xlsx",
			gdrive.CrawlRecord{
				Kind: gdrive.KindFile, FileID: "f", FileName: "budget.ods",
				MimeType: "application/vnd.oasis.opendocument.spreadsheet",
			},
			"f.xlsx.json",
		},
		{"a folder", gdrive.CrawlRecord{Kind: gdrive.KindFolder, FileID: "d"}, "d.folder.json"},
		{"a shortcut", gdrive.CrawlRecord{Kind: gdrive.KindShortcut, FileID: "s"}, "s.shortcut.json"},
		{
			"a name whose last dot is not an extension",
			gdrive.CrawlRecord{Kind: gdrive.KindFile, FileID: "f", FileName: "Minutes 2024.06.01 - weekly sync"},
			"f.json",
		},
		{
			"an overlong extension",
			gdrive.CrawlRecord{Kind: gdrive.KindFile, FileID: "f", FileName: "x." + strings.Repeat("a", 40)},
			"f.json",
		},
	}
	source := &GDriveSource{OutputDir: testOutputDir}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := driveRecordPath(testOutputDir, tt.record)
			if got != testOutputDir+tt.want {
				t.Errorf("driveRecordPath = %q, want %q", got, testOutputDir+tt.want)
			}
			if id := source.extractFileID(got); id != tt.record.FileID {
				t.Errorf("extractFileID(%q) = %q, want %q", got, id, tt.record.FileID)
			}
		})
	}
}

// A failing reconcile is retried within milliseconds by the work queue, so
// misses are counted per crawl interval, not per attempt.
func TestGDriveSyncRetriesDoNotUseUpTheMissedCrawlLimit(t *testing.T) {
	client := newFakeDriveClient()
	client.crawls["root"] = crawlOf(rootRecord("root"), fileRecord("doc1", "a.pdf", "application/pdf", t1))
	store := newMemStore()
	fakeClock := newClock()
	source := newTestSource(client, fakeClock)
	runSync(t, source, store)
	permissionsBefore := permissionsOf(store, "doc1")

	client.crawlErrs["root"] = &googleapi.Error{Code: http.StatusNotFound}
	fakeClock.step = time.Second
	for range 2 * missedCrawlLimit {
		if _, err := source.sync(context.Background(), store); !errors.Is(err, errAllRootsFailed) {
			t.Fatalf("sync error = %v, want errAllRootsFailed", err)
		}
	}

	record := readRecord(t, store, "doc1.pdf.json")
	if record.Status != gdrive.StatusSuccessful || record.MissedCrawls != 1 {
		t.Errorf("after rapid retries the record = {%q, missed %d}, want one counted miss",
			record.Status, record.MissedCrawls)
	}
	if permissionsOf(store, "doc1") != permissionsBefore {
		t.Error("rapid retries must not withdraw permissions")
	}
}

// Sidecars written before records carried a root could belong to any root,
// so while any root is incomplete they get the same 24h protection.
func TestGDriveSyncProtectsLegacySidecarsWhileARootIsIncomplete(t *testing.T) {
	client := newFakeDriveClient()
	incomplete := crawlOf(rootRecord("root"))
	incomplete.Incomplete = true
	client.crawls["root"] = incomplete
	store := newMemStore()
	store.files[testOutputDir+"old1.pdf"] = []byte("old content")
	store.files[testOutputDir+"old1.pdf.json"] = fmt.Appendf(nil,
		`{"filePath":"%sold1.pdf","uid":"old1:t"}`, testOutputDir)
	store.files[testOutputDir+"permissions/old1.json"] = []byte(`[{"type":"user"}]`)
	fakeClock := &testClock{now: time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC), step: time.Hour}
	source := newTestSource(client, fakeClock)

	for range 2 * missedCrawlLimit {
		runSync(t, source, store)
	}
	record := readRecord(t, store, "old1.pdf.json")
	if record.MissedCrawls != 0 || record.Status == DriveStatusDeleted {
		t.Errorf("within 24h the legacy record = {%q, missed %d}, want it protected", record.Status, record.MissedCrawls)
	}
	if permissionsOf(store, "old1") != `[{"type":"user"}]` {
		t.Error("a protected legacy item's permissions must be kept")
	}

	fakeClock.now = time.Date(2026, 3, 2, 1, 0, 0, 0, time.UTC)
	runSync(t, source, store)

	if readRecord(t, store, "old1.pdf.json").Status != DriveStatusDeleted || permissionsOf(store, "old1") != "[]" {
		t.Error("after 24h the legacy item must be marked deleted and denied")
	}
}

// The size in Drive's metadata can be missing, so the download itself is
// capped too, and an oversized download must not count as stored.
func TestGDriveSyncSkipsAFileThatTurnsOutTooLargeOnDownload(t *testing.T) {
	client := newFakeDriveClient()
	client.content["doc1"] = []byte("more than ten bytes")
	client.crawls["root"] = crawlOf(rootRecord("root"), fileRecord("doc1", "a.pdf", "application/pdf", t1))
	store := newMemStore()
	source := newTestSource(client, newClock())
	source.sizeLimit = 10

	stored := runSync(t, source, store)

	if len(stored) != 0 {
		t.Errorf("stored = %v, want the oversized file left out", stored)
	}
	if _, ok := store.files[testOutputDir+"doc1.pdf"]; ok {
		t.Error("oversized content must not be stored")
	}
	record := readRecord(t, store, "doc1.pdf.json")
	if record.Status != gdrive.StatusSkipped || record.Error != "skipped: file is larger than the 128 MB limit" {
		t.Errorf("record = {%q, %q}", record.Status, record.Error)
	}
}

// A JSON file where a record belongs, such as an earlier version's content,
// must not fail every crawl or be overwritten.
func TestGDriveSyncLeavesUnparsableContentAtARecordPath(t *testing.T) {
	client := newFakeDriveClient()
	client.crawls["root"] = crawlOf(rootRecord("root"), fileRecord("doc1", "events", "text/plain", t1))
	store := newMemStore()
	store.files[testOutputDir+"doc1.json"] = []byte(`["an", "array"]`)

	runSync(t, newTestSource(client, newClock()), store)

	if string(store.files[testOutputDir+"doc1.json"]) != `["an", "array"]` {
		t.Error("content at the record path must be left alone")
	}
	if !strings.Contains(permissionsOf(store, "doc1"), "owner-of-doc1") {
		t.Error("the item's permissions must still be refreshed, so a revocation takes effect")
	}
}

func TestMarkAbsent(t *testing.T) {
	start := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	tests := []struct {
		name         string
		record       DriveItemRecord
		steps        []absence
		gap          time.Duration
		wantWithdraw bool
		wantStatus   string
	}{
		{
			name: "confirmed misses far apart still need three",
			record: DriveItemRecord{
				Status: gdrive.StatusSuccessful, RawFileMetadata: RawFileMetadata{SourceType: "googleDrive"},
			},
			steps:      []absence{absenceMissing, absenceMissing},
			gap:        25 * time.Hour,
			wantStatus: gdrive.StatusSuccessful,
		},
		{
			name: "an outage after withdrawal keeps the status",
			record: DriveItemRecord{
				Status: gdrive.StatusInaccessible, RawFileMetadata: RawFileMetadata{SourceType: "googleDrive"},
				MissedCrawls:   missedCrawlLimit,
				FirstMissingAt: start.Add(-time.Hour).Format(time.RFC3339),
			},
			steps:        []absence{absenceUnknown},
			wantWithdraw: true,
			wantStatus:   gdrive.StatusInaccessible,
		},
		{
			name: "an unreadable tree withdraws after 24 hours",
			record: DriveItemRecord{
				Status: gdrive.StatusSuccessful, RawFileMetadata: RawFileMetadata{SourceType: "googleDrive"},
			},
			steps:        []absence{absenceUnknown, absenceUnknown},
			gap:          unknownGracePeriod,
			wantWithdraw: true,
			wantStatus:   DriveStatusDeleted,
		},
		{
			// Fail closed: the 24 hours count from the first miss of any kind.
			name: "a confirmed miss then 24 hours of unreadable tree withdraws",
			record: DriveItemRecord{
				Status: gdrive.StatusSuccessful, RawFileMetadata: RawFileMetadata{SourceType: "googleDrive"},
			},
			steps:        []absence{absenceMissing, absenceUnknown},
			gap:          unknownGracePeriod,
			wantWithdraw: true,
			wantStatus:   DriveStatusDeleted,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			record := tt.record
			now := start
			withdraw := false
			for _, step := range tt.steps {
				withdraw = record.markAbsent(step, now)
				now = now.Add(tt.gap)
			}
			if withdraw != tt.wantWithdraw || record.Status != tt.wantStatus {
				t.Errorf("after %v: withdraw = %v, status %q; want %v, %q",
					tt.steps, withdraw, record.Status, tt.wantWithdraw, tt.wantStatus)
			}
		})
	}
}

// New content must not be published under the previous revision's
// permissions, so a failed permissions read defers the download.
func TestGDriveSyncDefersNewContentWhenPermissionsCannotBeRead(t *testing.T) {
	client := newFakeDriveClient()
	client.content["doc1"] = []byte("v1")
	client.crawls["root"] = crawlOf(rootRecord("root"), fileRecord("doc1", "a.pdf", "application/pdf", t1))
	store := newMemStore()
	source := newTestSource(client, newClock())
	runSync(t, source, store)

	client.content["doc1"] = []byte("v2")
	client.crawls["root"] = crawlOf(rootRecord("root"), fileRecord("doc1", "a.pdf", "application/pdf", t2))
	client.permissionErrs["doc1"] = &googleapi.Error{Code: http.StatusServiceUnavailable}
	runSync(t, source, store)

	if client.downloadCount() != 1 {
		t.Errorf("downloads = %d, want the new revision deferred", client.downloadCount())
	}
	if string(store.files[testOutputDir+"doc1.pdf"]) != "v1" {
		t.Error("the stored content must stay at the revision its permissions describe")
	}
	if record := readRecord(t, store, "doc1.pdf.json"); record.UID != "doc1:"+t1 || record.Status != gdrive.StatusError {
		t.Errorf("record = {uid %q, status %q}, want the old uid kept and an error to retry", record.UID, record.Status)
	}
}

// Permissions granted without a record could never be withdrawn, so the
// record is written first and its write counts even if the permissions fail.
func TestGDriveSyncWritesTheRecordBeforeThePermissions(t *testing.T) {
	client := newFakeDriveClient()
	client.crawls["root"] = crawlOf(rootRecord("root"), fileRecord("doc1", "a.pdf", "application/pdf", t1))
	store := newMemStore()
	store.storeErr = errors.New("bucket unavailable")
	store.failPrefix = testOutputDir + "permissions/"
	source := newTestSource(client, newClock())

	_, err := source.sync(context.Background(), store)

	if !errors.Is(err, store.storeErr) {
		t.Fatalf("sync error = %v, want the permissions write failure", err)
	}
	if _, ok := store.files[testOutputDir+"doc1.pdf.json"]; !ok {
		t.Error("the record must exist even though the permissions write failed")
	}
	if source.MetadataWritten == 0 {
		t.Error("writes that completed before the failure must still be counted")
	}
}

// A root visible through its parent but with limited access lists nothing,
// so it is a refusal: its items must become inaccessible, not deleted.
func TestGDriveSyncLimitedAccessRootIsRefused(t *testing.T) {
	client := newFakeDriveClient()
	client.crawls["root"] = crawlOf(rootRecord("root"), fileRecord("doc1", "a.pdf", "application/pdf", t1))
	store := newMemStore()
	source := newTestSource(client, newClock())
	runSync(t, source, store)

	limited := rootRecord("root")
	limited.Status = gdrive.StatusInaccessible
	limited.Reason = gdrive.ReasonLimitedAccess
	client.crawls["root"] = crawlOf(limited)
	for range missedCrawlLimit {
		runSync(t, source, store)
	}

	if permissionsOf(store, "root") != "[]" {
		t.Error("a limited-access root must be denied to everyone")
	}
	if record := readRecord(t, store, "doc1.pdf.json"); record.Status != gdrive.StatusInaccessible {
		t.Errorf("an item under a limited-access root = %q, want inaccessible", record.Status)
	}
}

// If the first record write fails, no permissions may be granted, or an item
// that then leaves the source would keep a grant nothing can withdraw.
func TestGDriveSyncGrantsNothingWhenTheFirstRecordWriteFails(t *testing.T) {
	client := newFakeDriveClient()
	client.crawls["root"] = crawlOf(rootRecord("root"), fileRecord("doc1", "a.pdf", "application/pdf", t1))
	store := newMemStore()
	store.storeErr = errors.New("bucket unavailable")
	store.failPrefix = testOutputDir + "doc1.pdf.json"
	source := newTestSource(client, newClock())

	if _, err := source.sync(context.Background(), store); !errors.Is(err, store.storeErr) {
		t.Fatalf("sync error = %v, want the record write failure", err)
	}
	if _, ok := store.files[testOutputDir+"permissions/doc1.json"]; ok {
		t.Fatal("permissions were granted without a record")
	}

	store.storeErr = nil
	client.crawls["root"] = crawlOf(rootRecord("root"))
	for range missedCrawlLimit {
		runSync(t, source, store)
	}

	if _, ok := store.files[testOutputDir+"permissions/doc1.json"]; ok {
		t.Error("a removed item must not be left with a permission grant")
	}
}

// An export can be much larger than the size Drive reports; once a revision
// is found too large it must not be downloaded again on every crawl.
func TestGDriveSyncDoesNotRedownloadARevisionFoundTooLarge(t *testing.T) {
	client := newFakeDriveClient()
	client.content["doc1"] = []byte("more than ten bytes")
	client.crawls["root"] = crawlOf(rootRecord("root"), fileRecord("doc1", "a.pdf", "application/pdf", t1))
	store := newMemStore()
	source := newTestSource(client, newClock())
	source.sizeLimit = 10

	runSync(t, source, store)
	runSync(t, source, store)

	if client.downloadCount() != 1 {
		t.Errorf("downloads = %d, want the oversized revision fetched once", client.downloadCount())
	}
	if record := readRecord(t, store, "doc1.pdf.json"); record.Status != gdrive.StatusSkipped {
		t.Errorf("status = %q, want skipped", record.Status)
	}

	client.crawls["root"] = crawlOf(rootRecord("root"), fileRecord("doc1", "a.pdf", "application/pdf", t2))
	client.content["doc1"] = []byte("small")
	runSync(t, source, store)

	if client.downloadCount() != 2 {
		t.Errorf("downloads = %d, want a new revision fetched again", client.downloadCount())
	}
}

// JSON content whose sidecar is missing must never be rewritten as a record,
// even if it happens to have a "kind" key.
func TestGDriveSyncLeavesContentWithRecordLikeKeysAlone(t *testing.T) {
	client := newFakeDriveClient()
	client.crawls["root"] = crawlOf(rootRecord("root"))
	store := newMemStore()
	content := `{"kind":"drive#fileList","files":[]}`
	store.files[testOutputDir+"dump.json"] = []byte(content)
	source := newTestSource(client, newClock())

	for range missedCrawlLimit {
		runSync(t, source, store)
	}

	if string(store.files[testOutputDir+"dump.json"]) != content {
		t.Error("content with record-like keys was overwritten")
	}
}

// A root that Drive refuses on its own crawl but another root lists
// successfully keeps its real permissions.
func TestGDriveSyncDeniedRootSeenUnderAnotherRootKeepsItsPermissions(t *testing.T) {
	client := newFakeDriveClient()
	client.crawlErrs["rootA"] = &googleapi.Error{Code: http.StatusNotFound}
	client.crawls["rootB"] = crawlOf(rootRecord("rootB"), gdrive.CrawlRecord{
		Kind: gdrive.KindFolder, FileID: "rootA", FileName: "A", RootFolderID: "rootB",
		Status: gdrive.StatusSuccessful,
	})
	store := newMemStore()

	runSync(t, newTestSource(client, newClock(), "rootA", "rootB"), store)

	if record := readRecord(t, store, "rootA.folder.json"); record.Status != gdrive.StatusSuccessful {
		t.Errorf("status = %q, want the successful sighting", record.Status)
	}
	if permissionsOf(store, "rootA") == "[]" {
		t.Error("a folder seen successfully must not be denied to everyone")
	}
}

const sheetMimeType = "application/vnd.google-apps.spreadsheet"

// seedPDFExport stores a PDF export of item at name, with the record crawls
// that exported spreadsheets as PDF left beside it.
func seedPDFExport(t *testing.T, store *memStore, item gdrive.CrawlRecord, name string) {
	t.Helper()
	record := newDriveItemRecord(item)
	record.RawFileMetadata = RawFileMetadata{FilePath: testOutputDir + name, UID: item.FileID + ":" + item.UpdatedAt}
	data, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("marshalling record: %v", err)
	}
	store.files[testOutputDir+name] = []byte("%PDF")
	store.files[testOutputDir+name+".json"] = data
}

// driveFilesOf returns the names stored for fileID outside the permissions
// directory, sorted.
func driveFilesOf(store *memStore, fileID string) []string {
	var names []string
	for filePath := range store.files {
		if name := strings.TrimPrefix(filePath, testOutputDir); strings.HasPrefix(name, fileID+".") {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

func TestGDriveSyncStoresASheetAsXLSX(t *testing.T) {
	client := newFakeDriveClient()
	client.content["s1"] = []byte("PK")
	client.crawls["root"] = crawlOf(rootRecord("root"), fileRecord("s1", "Budget", sheetMimeType, t1))
	store := newMemStore()

	stored := runSync(t, newTestSource(client, newClock()), store)

	if got, want := driveFilesOf(store, "s1"), []string{"s1.xlsx", "s1.xlsx.json"}; !slices.Equal(got, want) {
		t.Errorf("files = %v, want %v", got, want)
	}
	if len(stored) != 1 || stored[0].FilePath != testOutputDir+"s1.xlsx" {
		t.Errorf("stored = %+v, want the xlsx copy", stored)
	}
}

// An uploaded .xlsx was once stored at this same path as a PDF export, so an
// unchanged one must be fetched again, and only once.
func TestGDriveSyncRefetchesAnUploadedXLSXStoredAsPDF(t *testing.T) {
	item := fileRecord("u1", "budget.xlsx", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", t1)
	client := newFakeDriveClient()
	client.content["u1"] = []byte("PK")
	client.crawls["root"] = crawlOf(rootRecord("root"), item)
	store := newMemStore()
	seedPDFExport(t, store, item, "u1.xlsx")
	source := newTestSource(client, newClock())

	runSync(t, source, store)

	if got := string(store.files[testOutputDir+"u1.xlsx"]); got != "PK" {
		t.Errorf("u1.xlsx holds %q, want the xlsx export in place of the PDF", got)
	}

	runSync(t, source, store)

	if client.downloadCount() != 1 {
		t.Errorf("downloads = %d, want 1: refetched once, then unchanged", client.downloadCount())
	}
}

// A download holds its share of the budget from before it starts until its
// content is stored.
func TestGDriveSyncReservesTheBudgetUntilTheContentIsStored(t *testing.T) {
	const sizeLimit = 60
	tests := []struct {
		name     string
		mimeType string
		size     int64
		want     int64
	}{
		{"an uploaded file reserves the size Drive reports", "application/pdf", 40, 40},
		{"a file without a size reserves the size limit", "application/pdf", 0, sizeLimit},
		{"a native file is exported, so it reserves the size limit", "application/vnd.google-apps.document", 40, sizeLimit},
		{"an uploaded Office file is exported too",
			"application/vnd.openxmlformats-officedocument.wordprocessingml.document", 40, sizeLimit},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			item := fileRecord("doc1", "doc1", tt.mimeType, t1)
			item.FileSize = tt.size
			client := newFakeDriveClient()
			client.content["doc1"] = []byte("content")
			client.crawls["root"] = crawlOf(rootRecord("root"), item)
			store := newMemStore()
			source := newTestSource(client, newClock())
			source.sizeLimit = sizeLimit
			source.DownloadBudget = newBudget(100)
			var whileDownloading, whileStoring int64
			client.onDownload = func() { whileDownloading = reserved(source.DownloadBudget) }
			store.onStore = func(filePath string) {
				if filePath == driveContentPath(testOutputDir, item) {
					whileStoring = reserved(source.DownloadBudget)
				}
			}

			runSync(t, source, store)

			if whileDownloading != tt.want || whileStoring != tt.want {
				t.Errorf("reserved %d while downloading and %d while storing, want %d",
					whileDownloading, whileStoring, tt.want)
			}
			if left := reserved(source.DownloadBudget); left != 0 {
				t.Errorf("%d bytes still reserved after the sync", left)
			}
		})
	}
}

// A crawl cancelled while a download waits for the budget gives the download
// up rather than starting it.
func TestGDriveSyncGivesUpADownloadWhenTheCrawlIsCancelledWhileItWaits(t *testing.T) {
	client := newFakeDriveClient()
	client.content["doc1"] = []byte("pdf")
	client.crawls["root"] = crawlOf(rootRecord("root"), fileRecord("doc1", "a.pdf", "application/pdf", t1))
	source := newTestSource(client, newClock())
	source.DownloadBudget = newBudget(10)
	release, err := source.DownloadBudget.Reserve(t.Context(), 10)
	if err != nil {
		t.Fatalf("spending the budget: %v", err)
	}
	defer release()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()

	_, err = source.sync(ctx, newMemStore())

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("sync returned %v, want the context's error", err)
	}
	if client.downloadCount() != 0 {
		t.Error("the file was downloaded without a reservation")
	}
}
