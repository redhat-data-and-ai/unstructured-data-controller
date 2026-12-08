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

package gdrive

import (
	"context"
	"errors"
	"io"
	"net/http"
	"testing"

	drive "google.golang.org/api/drive/v3"
	"google.golang.org/api/googleapi"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive/google"
)

// fakeDrive serves a fixed Drive: metadata by ID, children by folder ID.
type fakeDrive struct {
	files    map[string]*drive.File
	children map[string][]string
	getErrs  map[string]error
	listErrs map[string]error
	listed   []string
}

var _ google.GoogleClient = (*fakeDrive)(nil)

func (f *fakeDrive) GetFileMetadata(_ context.Context, fileID string, _ int) (*drive.File, error) {
	if err := f.getErrs[fileID]; err != nil {
		return nil, err
	}
	file, ok := f.files[fileID]
	if !ok {
		return nil, &googleapi.Error{Code: http.StatusNotFound}
	}
	return file, nil
}

func (f *fakeDrive) ListFolderContents(_ context.Context, folderID string, _ int) ([]*drive.File, error) {
	f.listed = append(f.listed, folderID)
	if err := f.listErrs[folderID]; err != nil {
		return nil, err
	}
	items := make([]*drive.File, 0, len(f.children[folderID]))
	for _, childID := range f.children[folderID] {
		items = append(items, f.files[childID])
	}
	return items, nil
}

func (*fakeDrive) GetFilePermissions(context.Context, string, int) ([]*drive.Permission, error) {
	return nil, nil
}

func (*fakeDrive) GetGroupMembers(context.Context, string) ([]string, error) { return nil, nil }

func (*fakeDrive) DownloadFile(context.Context, string, int) (io.ReadCloser, error) {
	return nil, errors.New("not implemented")
}

func (*fakeDrive) Close() {}

const rootID = "root"

func driveFolder(id, name string) *drive.File {
	return &drive.File{
		Id: id, Name: name, MimeType: folderMimeType,
		Capabilities: &drive.FileCapabilities{CanListChildren: true},
	}
}

func driveFile(id, name string) *drive.File {
	return &drive.File{Id: id, Name: name, MimeType: "application/pdf", ModifiedTime: "2026-01-01T00:00:00Z"}
}

func driveShortcut(id, name, targetID, targetMimeType string) *drive.File {
	return &drive.File{
		Id: id, Name: name, MimeType: shortcutMimeType,
		ShortcutDetails: &drive.FileShortcutDetails{TargetId: targetID, TargetMimeType: targetMimeType},
	}
}

func forbidden(reason string) error {
	return &googleapi.Error{Code: http.StatusForbidden, Errors: []googleapi.ErrorItem{{Reason: reason}}}
}

func newFakeDrive(files ...*drive.File) *fakeDrive {
	fake := &fakeDrive{
		files:    map[string]*drive.File{},
		children: map[string][]string{},
		getErrs:  map[string]error{},
		listErrs: map[string]error{},
	}
	for _, driveItem := range files {
		fake.files[driveItem.Id] = driveItem
	}
	return fake
}

func crawl(t *testing.T, fake *fakeDrive, skip ...string) *CrawlResult {
	t.Helper()
	client := &Client{googleClient: fake}
	result, err := client.CrawlFolder(context.Background(), rootID, skip, 0)
	if err != nil {
		t.Fatalf("CrawlFolder returned %v", err)
	}
	return result
}

func byID(records []CrawlRecord) map[string]CrawlRecord {
	recordsByID := make(map[string]CrawlRecord, len(records))
	for _, record := range records {
		recordsByID[record.FileID] = record
	}
	return recordsByID
}

func assertRecord(t *testing.T, records map[string]CrawlRecord, id, kind, status, reason string) CrawlRecord {
	t.Helper()
	record, ok := records[id]
	if !ok {
		t.Fatalf("no record for %s", id)
	}
	if record.Kind != kind || record.Status != status || record.Reason != reason {
		t.Errorf("record %s = {kind %q, status %q, reason %q}, want {%q, %q, %q}",
			id, record.Kind, record.Status, record.Reason, kind, status, reason)
	}
	return record
}

func TestCrawlFolderRecordsEveryItemKind(t *testing.T) {
	fake := newFakeDrive(
		driveFolder(rootID, "Root"),
		driveFolder("sub", "Sub"),
		driveFile("doc", "doc.pdf"),
		driveFile("nested", "nested.pdf"),
		driveShortcut("toFile", "Link to target", "target", "application/pdf"),
		driveFile("target", "target.pdf"),
		driveShortcut("toFolder", "Link to shared", "shared", folderMimeType),
		driveFolder("shared", "Shared"),
		driveFile("inShared", "in-shared.pdf"),
	)
	fake.children[rootID] = []string{"sub", "doc", "toFile", "toFolder"}
	fake.children["sub"] = []string{"nested"}
	fake.children["shared"] = []string{"inShared"}

	result := crawl(t, fake)
	records := byID(result.Records)

	assertRecord(t, records, rootID, KindFolder, StatusSuccessful, "")
	sub := assertRecord(t, records, "sub", KindFolder, StatusSuccessful, "")
	if sub.ParentFolderID != rootID || sub.ParentFolderName != "Root" || sub.RootFolderID != rootID {
		t.Errorf("sub folder lineage = %+v", sub)
	}
	assertRecord(t, records, "doc", KindFile, StatusSuccessful, "")
	assertRecord(t, records, "nested", KindFile, StatusSuccessful, "")

	toFile := assertRecord(t, records, "toFile", KindShortcut, StatusSuccessful, "")
	if toFile.ShortcutTargetID != "target" {
		t.Errorf("shortcut target = %q, want target", toFile.ShortcutTargetID)
	}
	target := assertRecord(t, records, "target", KindFile, StatusSuccessful, "")
	if target.ParentFolderID != rootID {
		t.Errorf("a shortcut's target is filed under the shortcut's folder, got %q", target.ParentFolderID)
	}

	assertRecord(t, records, "toFolder", KindShortcut, StatusSuccessful, "")
	assertRecord(t, records, "shared", KindFolder, StatusSuccessful, "")
	assertRecord(t, records, "inShared", KindFile, StatusSuccessful, "")

	if len(result.Records) != 9 {
		t.Errorf("got %d records, want one per item (9)", len(result.Records))
	}
	if result.Incomplete {
		t.Error("a fully read tree must not be incomplete")
	}
}

func TestCrawlFolderShortcutTargets(t *testing.T) {
	tests := []struct {
		name           string
		targetErr      error
		targetMimeType string
		wantStatus     string
		wantReason     string
		wantIncomplete bool
		wantFolders    int
		wantFiles      int
	}{
		{
			name:           "an unshared file target is inaccessible",
			targetErr:      &googleapi.Error{Code: http.StatusNotFound},
			targetMimeType: "application/pdf",
			wantStatus:     StatusInaccessible,
			wantReason:     ReasonTargetDenied,
			wantFiles:      1,
		},
		{
			name:           "a forbidden folder target is inaccessible",
			targetErr:      forbidden("insufficientFilePermissions"),
			targetMimeType: folderMimeType,
			wantStatus:     StatusInaccessible,
			wantReason:     ReasonTargetDenied,
			wantFolders:    1,
		},
		{
			name:           "an outage is an error to retry, not an unshared target",
			targetErr:      &googleapi.Error{Code: http.StatusServiceUnavailable},
			targetMimeType: "application/pdf",
			wantStatus:     StatusError,
			wantReason:     ReasonTargetFailed,
			wantIncomplete: true,
		},
		{
			name:           "a rate limit is an error to retry, not an unshared target",
			targetErr:      forbidden("rateLimitExceeded"),
			targetMimeType: folderMimeType,
			wantStatus:     StatusError,
			wantReason:     ReasonTargetFailed,
			wantIncomplete: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFakeDrive(driveFolder(rootID, "Root"), driveShortcut("link", "Budget", "hidden", tt.targetMimeType))
			fake.children[rootID] = []string{"link"}
			fake.getErrs["hidden"] = tt.targetErr

			result := crawl(t, fake)
			records := byID(result.Records)

			link := assertRecord(t, records, "link", KindShortcut, tt.wantStatus, tt.wantReason)
			if link.ShortcutTargetID != "hidden" || link.FileName != "Budget" {
				t.Errorf("shortcut record = %+v, want its own name and the target ID", link)
			}
			if _, ok := records["hidden"]; ok {
				t.Error("an unreadable target must not get a record of its own")
			}
			if result.Incomplete != tt.wantIncomplete {
				t.Errorf("Incomplete = %v, want %v", result.Incomplete, tt.wantIncomplete)
			}
			if got := len(result.InaccessibleItems.ShortcutTargetFolders); got != tt.wantFolders {
				t.Errorf("inaccessible shortcut folders = %d, want %d", got, tt.wantFolders)
			}
			if got := len(result.InaccessibleItems.ShortcutTargetFiles); got != tt.wantFiles {
				t.Errorf("inaccessible shortcut files = %d, want %d", got, tt.wantFiles)
			}
		})
	}
}

func TestCrawlFolderListingFailures(t *testing.T) {
	tests := []struct {
		name           string
		listErr        error
		wantStatus     string
		wantReason     string
		wantIncomplete bool
	}{
		{
			name:           "an outage leaves the tree incomplete",
			listErr:        &googleapi.Error{Code: http.StatusInternalServerError},
			wantStatus:     StatusError,
			wantReason:     ReasonListFailed,
			wantIncomplete: true,
		},
		{
			name:       "a refusal is inaccessible and complete",
			listErr:    &googleapi.Error{Code: http.StatusNotFound},
			wantStatus: StatusInaccessible,
			wantReason: ReasonFolderDenied,
		},
		{
			name:           "a network error leaves the tree incomplete",
			listErr:        errors.New("connection reset by peer"),
			wantStatus:     StatusError,
			wantReason:     ReasonListFailed,
			wantIncomplete: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFakeDrive(driveFolder(rootID, "Root"), driveFolder("sub", "Sub"))
			fake.children[rootID] = []string{"sub"}
			fake.listErrs["sub"] = tt.listErr

			result := crawl(t, fake)

			assertRecord(t, byID(result.Records), "sub", KindFolder, tt.wantStatus, tt.wantReason)
			if result.Incomplete != tt.wantIncomplete {
				t.Errorf("Incomplete = %v, want %v", result.Incomplete, tt.wantIncomplete)
			}
			if len(result.InaccessibleItems.Folders) != 1 {
				t.Errorf("inaccessible folders = %d, want 1", len(result.InaccessibleItems.Folders))
			}
		})
	}
}

// A limited-access folder lists as empty, so it used to be recorded as an
// empty folder and its contents were silently missed.
func TestCrawlFolderLimitedAccessFolderIsInaccessible(t *testing.T) {
	restricted := driveFolder("restricted", "Restricted")
	restricted.Capabilities.CanListChildren = false
	fake := newFakeDrive(driveFolder(rootID, "Root"), restricted)
	fake.children[rootID] = []string{"restricted"}

	result := crawl(t, fake)

	assertRecord(t, byID(result.Records), "restricted", KindFolder, StatusInaccessible, ReasonLimitedAccess)
	for _, listed := range fake.listed {
		if listed == "restricted" {
			t.Error("a limited-access folder must not be listed")
		}
	}
	if result.Incomplete {
		t.Error("a limited-access folder is a definite answer, not an incomplete crawl")
	}
}

func TestCrawlFolderEmptyFolderIsSuccessful(t *testing.T) {
	fake := newFakeDrive(driveFolder(rootID, "Root"), driveFolder("empty", "Empty"))
	fake.children[rootID] = []string{"empty"}

	result := crawl(t, fake)

	assertRecord(t, byID(result.Records), "empty", KindFolder, StatusSuccessful, "")
	if len(result.InaccessibleItems.Folders) != 0 {
		t.Errorf("an empty folder must not be inaccessible: %+v", result.InaccessibleItems.Folders)
	}
}

func TestCrawlFolderSkipList(t *testing.T) {
	fake := newFakeDrive(
		driveFolder(rootID, "Root"),
		driveFolder("drafts", "Drafts"),
		driveFile("draft", "draft.pdf"),
		driveShortcut("link", "Link", "archive", folderMimeType),
		driveFolder("archive", "Drafts"),
	)
	fake.children[rootID] = []string{"drafts", "link"}
	fake.children["drafts"] = []string{"draft"}

	result := crawl(t, fake, "Drafts")
	records := byID(result.Records)

	assertRecord(t, records, "drafts", KindFolder, StatusSkipped, ReasonSkipList)
	assertRecord(t, records, "archive", KindFolder, StatusSkipped, ReasonSkipList)
	assertRecord(t, records, "link", KindShortcut, StatusSuccessful, "")
	if _, ok := records["draft"]; ok {
		t.Error("a file under a skipped folder must not be crawled")
	}
}

func TestCrawlFolderShortcutWithoutTargetIsSkipped(t *testing.T) {
	broken := &drive.File{Id: "broken", Name: "Broken", MimeType: shortcutMimeType}
	fake := newFakeDrive(driveFolder(rootID, "Root"), broken)
	fake.children[rootID] = []string{"broken"}

	result := crawl(t, fake)

	assertRecord(t, byID(result.Records), "broken", KindShortcut, StatusSkipped, ReasonNoTarget)
}

func TestCrawlFolderVisitsAFolderOnce(t *testing.T) {
	fake := newFakeDrive(driveFolder(rootID, "Root"), driveShortcut("loop", "Back to root", rootID, folderMimeType))
	fake.children[rootID] = []string{"loop"}

	result := crawl(t, fake)

	folders := 0
	for _, record := range result.Records {
		if record.Kind == KindFolder {
			folders++
		}
	}
	if folders != 1 {
		t.Errorf("got %d folder records for a shortcut cycle, want 1", folders)
	}
	if len(fake.listed) != 1 {
		t.Errorf("listed %v, want root once", fake.listed)
	}
}

// The listing's copy of a shortcut's target MIME type can be stale, so the
// target's own metadata decides whether it is followed as a folder.
func TestCrawlFolderUsesTheTargetsOwnMimeType(t *testing.T) {
	fake := newFakeDrive(
		driveFolder(rootID, "Root"),
		driveShortcut("link", "Link", "target", "application/pdf"),
		driveFolder("target", "Now a folder"),
		driveFile("inside", "inside.pdf"),
	)
	fake.children[rootID] = []string{"link"}
	fake.children["target"] = []string{"inside"}

	records := byID(crawl(t, fake).Records)

	assertRecord(t, records, "target", KindFolder, StatusSuccessful, "")
	assertRecord(t, records, "inside", KindFile, StatusSuccessful, "")
}

// A direct get returns a trashed target even though listings leave it out, so
// the crawler must not record it as a live file.
func TestCrawlFolderShortcutToATrashedTarget(t *testing.T) {
	tests := []struct {
		name       string
		trashed    bool
		wantStatus string
		wantReason string
		wantTarget bool
	}{
		{"a live target is followed", false, StatusSuccessful, "", true},
		{"a trashed target is skipped", true, StatusSkipped, ReasonTargetTrashed, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			target := driveFile("target", "target.pdf")
			target.Trashed = tt.trashed
			fake := newFakeDrive(driveFolder(rootID, "Root"), driveShortcut("link", "Link", "target", "application/pdf"), target)
			fake.children[rootID] = []string{"link"}

			records := byID(crawl(t, fake).Records)

			assertRecord(t, records, "link", KindShortcut, tt.wantStatus, tt.wantReason)
			if _, ok := records["target"]; ok != tt.wantTarget {
				t.Errorf("target recorded = %v, want %v", ok, tt.wantTarget)
			}
		})
	}
}

func TestCrawlFolderUnreadableRoot(t *testing.T) {
	fake := newFakeDrive()
	fake.getErrs[rootID] = &googleapi.Error{Code: http.StatusNotFound}
	client := &Client{googleClient: fake}

	result, err := client.CrawlFolder(context.Background(), rootID, nil, 0)

	if err == nil {
		t.Fatalf("CrawlFolder returned %+v, want an error", result)
	}
	if !google.IsAccessDenied(err) {
		t.Errorf("error %v must still classify as access denied after wrapping", err)
	}
}

func TestCrawlFolderRecordsEachFilesFolderPath(t *testing.T) {
	fake := newFakeDrive(
		driveFolder(rootID, "Finance"),
		driveFile("top", "top.pdf"),
		driveFolder("year", "2026"),
		driveFolder("quarter", "Q3"),
		driveFile("report", "report.pdf"),
		driveShortcut("toFolder", "Linked", "shared", folderMimeType),
		driveFolder("shared", "Shared Reports"),
		driveFile("linked", "linked.pdf"),
		driveShortcut("toFile", "Link to target", "target", "application/pdf"),
		driveFile("target", "target.pdf"),
	)
	fake.children[rootID] = []string{"top", "year", "toFolder", "toFile"}
	fake.children["year"] = []string{"quarter"}
	fake.children["quarter"] = []string{"report"}
	fake.children["shared"] = []string{"linked"}

	records := byID(crawl(t, fake).Records)
	want := map[string]string{
		"top":    "Finance",
		"report": "Finance/2026/Q3",
		// A shortcut folder takes the shortcut's name, not its target's.
		"linked": "Finance/Linked",
		"target": "Finance",
	}
	for id, folderPath := range want {
		if got := records[id].FolderPath; got != folderPath {
			t.Errorf("%s: FolderPath = %q, want %q", id, got, folderPath)
		}
	}
}
