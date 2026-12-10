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
	"path"
	"strings"
	"time"

	"github.com/redhat-data-and-ai/unstructured-data-controller/api/v1alpha1"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive/google"
)

// DriveStatusDeleted marks an item that has been absent from the source for
// long enough to be considered gone. Nothing is removed from the filestore.
const DriveStatusDeleted = "deleted"

const (
	// missedCrawlLimit is how many crawls in a row an item must be absent
	// before it is marked deleted or inaccessible.
	missedCrawlLimit = 3
	// missedCrawlInterval is the least time between two counted misses, the
	// crawler's resync interval, so the error-backoff retries of a failing
	// reconcile cannot use up the limit within seconds.
	missedCrawlInterval = 2 * time.Minute
	// unknownGracePeriod is how long an item keeps its last state while the
	// part of the tree it was in cannot be read.
	unknownGracePeriod = 24 * time.Hour

	driveFileURLFormat = "https://drive.google.com/open?id=%s"

	reasonTooLarge          = "file is larger than the 128 MB limit"
	reasonNotDownloadable   = "file type cannot be downloaded"
	reasonDownloadDenied    = "the service account is not allowed to download this file"
	reasonDownloadFailed    = "file could not be downloaded, will retry"
	reasonPermissionsFailed = "permissions could not be read, will retry"
	reasonGone              = "no longer found in the source"
	reasonNoLongerShared    = "no longer shared with the service account"

	// maxExtensionLength bounds the extension taken from a file name. A name
	// like "Minutes 2024.06.01 - <long text>" would otherwise yield a path
	// segment longer than the filesystem allows and fail every crawl.
	maxExtensionLength = 16
)

// denyAllPermissions is written for an item nobody should see any more: an
// empty permission list grants no row access.
var denyAllPermissions = []byte("[]")

// DriveItemRecord is the JSON the crawler keeps for one Google Drive item.
// For a file it is the file's metadata sidecar, so RawFileMetadata stays
// where existing readers look for it; folders and shortcuts, which have no
// content, get one of their own.
type DriveItemRecord struct {
	RawFileMetadata
	FileName   string `json:"fileName,omitempty"`
	FileURL    string `json:"fileURL,omitempty"`
	SourceType string `json:"sourceType,omitempty"`
	// Error is empty for a successful item and otherwise starts with the
	// status, e.g. "inaccessible: ...", so it can be filtered on.
	Error            string `json:"error,omitempty"`
	Kind             string `json:"kind,omitempty"`
	Status           string `json:"status,omitempty"`
	MimeType         string `json:"mimeType,omitempty"`
	ModifiedTime     string `json:"modifiedTime,omitempty"`
	RootFolderID     string `json:"rootFolderID,omitempty"`
	ParentFolderID   string `json:"parentFolderID,omitempty"`
	ParentFolderName string `json:"parentFolderName,omitempty"`
	ShortcutTargetID string `json:"shortcutTargetID,omitempty"`
	// MissedCrawls, FirstMissingAt and LastMissedAt (RFC 3339) track an item
	// absent from recent crawls, and are cleared once it is seen again.
	MissedCrawls   int    `json:"missedCrawls,omitempty"`
	FirstMissingAt string `json:"firstMissingAt,omitempty"`
	LastMissedAt   string `json:"lastMissedAt,omitempty"`
}

// newDriveItemRecord builds the record for an item seen in this crawl.
func newDriveItemRecord(item gdrive.CrawlRecord) DriveItemRecord {
	record := DriveItemRecord{
		FileName:         item.FileName,
		FileURL:          fmt.Sprintf(driveFileURLFormat, item.FileID),
		SourceType:       string(v1alpha1.TypeGoogleDrive),
		Kind:             item.Kind,
		MimeType:         item.MimeType,
		ModifiedTime:     item.UpdatedAt,
		RootFolderID:     item.RootFolderID,
		ParentFolderID:   item.ParentFolderID,
		ParentFolderName: item.ParentFolderName,
		ShortcutTargetID: item.ShortcutTargetID,
	}
	record.setStatus(item.Status, item.Reason)
	return record
}

func (r *DriveItemRecord) setStatus(status, reason string) {
	r.Status = status
	r.Error = ""
	if status != gdrive.StatusSuccessful {
		r.Error = status + ": " + reason
	}
}

// absence is why an item known from an earlier crawl was not seen in this one.
type absence int

const (
	// absenceMissing: the item's part of the tree was read and it was not there.
	absenceMissing absence = iota
	// absenceDenied: Drive refused access to the item or to its root.
	absenceDenied
	// absenceUnknown: the item's part of the tree could not be read.
	absenceUnknown
)

// markAbsent advances an absent item's record and reports whether it has now
// been absent long enough that its permissions must be withdrawn.
func (r *DriveItemRecord) markAbsent(reason absence, now time.Time) bool {
	if r.SourceType == "" {
		// Sidecars written before item records carried these.
		r.SourceType = string(v1alpha1.TypeGoogleDrive)
		r.Kind = gdrive.KindFile
	}

	firstMissing, err := time.Parse(time.RFC3339, r.FirstMissingAt)
	if err != nil {
		firstMissing = now
		r.FirstMissingAt = now.UTC().Format(time.RFC3339)
	}
	// Capped so a record that has settled stops changing every crawl.
	if reason != absenceUnknown && r.MissedCrawls < missedCrawlLimit {
		lastMissed, err := time.Parse(time.RFC3339, r.LastMissedAt)
		if err != nil || now.Sub(lastMissed) >= missedCrawlInterval {
			r.MissedCrawls++
			r.LastMissedAt = now.UTC().Format(time.RFC3339)
		}
	}
	if reason == absenceUnknown {
		// An outage says nothing new about an item already withdrawn.
		if r.MissedCrawls >= missedCrawlLimit {
			return true
		}
		if now.Sub(firstMissing) < unknownGracePeriod {
			return false
		}
	} else if r.MissedCrawls < missedCrawlLimit {
		return false
	}

	if reason == absenceDenied {
		r.setStatus(gdrive.StatusInaccessible, reasonNoLongerShared)
	} else {
		r.setStatus(DriveStatusDeleted, reasonGone)
	}
	return true
}

// driveContentPath is where a file's content is stored, with the extension of
// what DownloadFile returns for it. Otherwise the file name's extension is
// kept, unless it is overlong or contains whitespace and so is not a real one.
func driveContentPath(outputDir string, item gdrive.CrawlRecord) string {
	ext := google.StoredExtension(item.MimeType)
	if ext == "" {
		ext = path.Ext(item.FileName)
		if len(ext) > maxExtensionLength || strings.ContainsAny(ext, " \t") {
			ext = ""
		}
	}
	return path.Join(outputDir, item.FileID+ext)
}

// driveRecordPath is where an item's record is stored: a file's metadata
// sidecar, or <id>.<kind>.json for an item with no content. The second dot
// matters, because downstream readers select records by the pattern *.*.json;
// a file with no extension keeps its existing one-dot sidecar, <id>.json.
func driveRecordPath(outputDir string, item gdrive.CrawlRecord) string {
	if item.Kind == gdrive.KindFile {
		return MetadataPath(driveContentPath(outputDir, item))
	}
	return path.Join(outputDir, item.FileID+"."+item.Kind+".json")
}

func drivePermissionsPath(outputDir, fileID string) string {
	return path.Join(outputDir, "permissions", fileID+".json")
}

// recordPaths picks the records out of the stored paths for one item: the
// JSON files that are not themselves the content of a JSON file, whose
// sidecar would be the same path plus ".json".
func recordPaths(itemPaths []string) []string {
	present := make(map[string]bool, len(itemPaths))
	for _, itemPath := range itemPaths {
		present[itemPath] = true
	}
	var records []string
	for _, itemPath := range itemPaths {
		if strings.HasSuffix(itemPath, ".json") && !present[MetadataPath(itemPath)] {
			records = append(records, itemPath)
		}
	}
	return records
}

// errNotARecord means a stored JSON file does not parse as a record, as with
// the content of an uploaded .json file.
var errNotARecord = errors.New("not a drive item record")

// readDriveRecord returns the record stored at recordPath and its raw bytes,
// or nil for both if there is none. It fails with errNotARecord if the file
// does not parse as a record.
func readDriveRecord(ctx context.Context, store objectStore, recordPath string) (*DriveItemRecord, []byte, error) {
	exists, err := store.Exists(ctx, recordPath)
	if err != nil {
		return nil, nil, fmt.Errorf("checking %s: %w", recordPath, err)
	}
	if !exists {
		return nil, nil, nil
	}
	data, err := store.Retrieve(ctx, recordPath)
	if err != nil {
		return nil, nil, fmt.Errorf("reading %s: %w", recordPath, err)
	}
	var record DriveItemRecord
	if err := json.Unmarshal(data, &record); err != nil {
		return nil, nil, fmt.Errorf("%w: %s: %w", errNotARecord, recordPath, err)
	}
	return &record, data, nil
}

// storeIfChanged writes data unless previous already holds it, and reports
// whether it wrote. Unchanged records are not rewritten because every write
// is uploaded again downstream.
func storeIfChanged(ctx context.Context, store objectStore, filePath string, data, previous []byte) (bool, error) {
	if previous != nil && bytes.Equal(data, previous) {
		return false, nil
	}
	if err := store.Store(ctx, filePath, data); err != nil {
		return false, fmt.Errorf("storing %s: %w", filePath, err)
	}
	return true, nil
}

// retrieveIfExists returns the bytes at filePath, or nil if there is nothing
// there.
func retrieveIfExists(ctx context.Context, store objectStore, filePath string) ([]byte, error) {
	exists, err := store.Exists(ctx, filePath)
	if err != nil {
		return nil, fmt.Errorf("checking %s: %w", filePath, err)
	}
	if !exists {
		return nil, nil
	}
	data, err := store.Retrieve(ctx, filePath)
	if err != nil {
		return nil, fmt.Errorf("reading %s: %w", filePath, err)
	}
	return data, nil
}
