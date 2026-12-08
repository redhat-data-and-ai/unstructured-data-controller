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
	"fmt"
	"path"
	"sync"

	"google.golang.org/api/drive/v3"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive/google"
)

const (
	folderMimeType   = "application/vnd.google-apps.folder"
	shortcutMimeType = "application/vnd.google-apps.shortcut"
)

// Reasons recorded on items that were not crawled successfully.
const (
	ReasonSkipList      = "folder is in the skip list"
	ReasonNoTarget      = "shortcut has no target"
	ReasonLimitedAccess = "folder has limited access and is not shared directly with the service account"
	ReasonFolderDenied  = "folder is not shared with the service account"
	ReasonTargetDenied  = "shortcut target is not shared with the service account"
	ReasonListFailed    = "folder could not be listed, will retry"
	ReasonTargetFailed  = "shortcut target could not be read, will retry"
	ReasonTargetTrashed = "shortcut target is in the trash"
)

// CrawlResult holds the output of a folder crawl.
type CrawlResult struct {
	mu                sync.Mutex
	Records           []CrawlRecord
	InaccessibleItems InaccessibleItems
	// Incomplete is set when part of the tree could not be read for a
	// reason other than access, so items missing from Records may still
	// exist.
	Incomplete bool
}

// crawlState bundles the shared parameters threaded through
// the recursive crawl so that individual methods stay under
// the argument-count limit.
type crawlState struct {
	ctx            context.Context
	rootFolderID   string
	visitedFolders *sync.Map
	skipSet        map[string]bool
	maxRetries     int
	result         *CrawlResult
}

// CrawlFolder recursively crawls a root folder and returns a record for
// every file, folder and shortcut it finds, including the root. It returns
// an error only when the root itself cannot be read.
func (c *Client) CrawlFolder(
	ctx context.Context,
	rootFolderID string,
	skipFolderNames []string,
	maxRetries int,
) (*CrawlResult, error) {
	logger := log.FromContext(ctx).WithValues(
		"rootFolderID", rootFolderID,
	)

	rootFolder, err := c.googleClient.GetFileMetadata(
		ctx, rootFolderID, maxRetries)
	if err != nil {
		logger.Error(err, "failed to get root folder metadata")
		return nil, fmt.Errorf(
			"failed to get root folder metadata for %s: %w",
			rootFolderID, err)
	}

	logger.Info("starting folder crawl",
		"rootFolderName", rootFolder.Name,
	)

	skipSet := make(map[string]bool, len(skipFolderNames))
	for _, name := range skipFolderNames {
		skipSet[name] = true
	}

	s := &crawlState{
		ctx:            ctx,
		rootFolderID:   rootFolderID,
		visitedFolders: &sync.Map{},
		skipSet:        skipSet,
		maxRetries:     maxRetries,
		result:         &CrawlResult{},
	}

	c.crawlCollectEntries(s, rootFolder, "", "", rootFolder.Name, nil)

	inaccessibleCount := len(s.result.InaccessibleItems.Folders) +
		len(s.result.InaccessibleItems.Files) +
		len(s.result.InaccessibleItems.ShortcutTargetFolders) +
		len(s.result.InaccessibleItems.ShortcutTargetFiles)
	logger.Info("folder crawl completed",
		"recordCount", len(s.result.Records),
		"inaccessibleCount", inaccessibleCount,
		"incomplete", s.result.Incomplete,
	)

	return s.result, nil
}

// crawlCollectEntries records a folder and recursively traverses it.
// fromShortcutID is set when the folder was reached through a shortcut.
func (c *Client) crawlCollectEntries(
	s *crawlState,
	folder *drive.File,
	parentFolderID string,
	parentFolderName string,
	folderPath string,
	fromShortcutID *string,
) {
	logger := log.FromContext(s.ctx).WithValues(
		"folderID", folder.Id,
		"folderName", folder.Name,
		"rootFolderID", s.rootFolderID,
	)

	// Cycle detection
	if _, visited := s.visitedFolders.LoadOrStore(folder.Id, true); visited {
		logger.Info("skipping already visited folder")
		return
	}

	record := CrawlRecord{
		Kind:             KindFolder,
		FileID:           folder.Id,
		FileName:         folder.Name,
		MimeType:         folderMimeType,
		CreatedAt:        folder.CreatedTime,
		UpdatedAt:        folder.ModifiedTime,
		RootFolderID:     s.rootFolderID,
		ParentFolderID:   parentFolderID,
		ParentFolderName: parentFolderName,
	}

	if s.skipSet[folder.Name] {
		logger.Info("skipping folder (in skip list)")
		record.Status = StatusSkipped
		record.Reason = ReasonSkipList
		s.result.appendRecord(record)
		return
	}

	// A limited-access folder is visible through its parent, but its
	// listing is always empty, so it would otherwise pass for empty.
	if folder.Capabilities != nil && !folder.Capabilities.CanListChildren {
		logger.Info("folder has limited access")
		s.result.appendInaccessibleFolder(s.rootFolderID, folder, fromShortcutID)
		record.Status = StatusInaccessible
		record.Reason = ReasonLimitedAccess
		s.result.appendRecord(record)
		return
	}

	logger.Info("crawling folder")

	items, err := c.googleClient.ListFolderContents(
		s.ctx, folder.Id, s.maxRetries)
	if err != nil {
		logger.Error(err, "failed to list folder contents")
		s.result.appendInaccessibleFolder(s.rootFolderID, folder, fromShortcutID)
		if google.IsAccessDenied(err) {
			record.Status = StatusInaccessible
			record.Reason = ReasonFolderDenied
		} else {
			s.result.markIncomplete()
			record.Status = StatusError
			record.Reason = ReasonListFailed
		}
		s.result.appendRecord(record)
		return
	}

	logger.Info("listed folder contents", "itemCount", len(items))
	record.Status = StatusSuccessful
	s.result.appendRecord(record)

	for _, item := range items {
		switch item.MimeType {
		case folderMimeType:
			c.crawlCollectEntries(s, item, folder.Id, folder.Name, path.Join(folderPath, item.Name), nil)
		case shortcutMimeType:
			c.handleShortcut(s, item, folder.Id, folder.Name, folderPath)
		default:
			s.result.appendRecord(buildCrawlRecord(
				item, folder.Id, folder.Name, folderPath, s.rootFolderID))
			logger.V(1).Info("recorded file",
				"fileID", item.Id,
				"fileName", item.Name,
			)
		}
	}
}

// handleShortcut records a shortcut and follows it to its target.
func (c *Client) handleShortcut(
	s *crawlState,
	item *drive.File,
	parentFolderID string,
	parentFolderName string,
	parentFolderPath string,
) {
	logger := log.FromContext(s.ctx).WithValues(
		"shortcutID", item.Id,
		"shortcutName", item.Name,
	)

	record := CrawlRecord{
		Kind:             KindShortcut,
		FileID:           item.Id,
		FileName:         item.Name,
		MimeType:         shortcutMimeType,
		CreatedAt:        item.CreatedTime,
		UpdatedAt:        item.ModifiedTime,
		RootFolderID:     s.rootFolderID,
		ParentFolderID:   parentFolderID,
		ParentFolderName: parentFolderName,
	}

	if item.ShortcutDetails == nil || item.ShortcutDetails.TargetId == "" {
		logger.Info("shortcut has no details, skipping")
		record.Status = StatusSkipped
		record.Reason = ReasonNoTarget
		s.result.appendRecord(record)
		return
	}

	targetID := item.ShortcutDetails.TargetId
	record.ShortcutTargetID = targetID
	logger.Info("processing shortcut", "targetID", targetID)

	target, err := c.googleClient.GetFileMetadata(
		s.ctx, targetID, s.maxRetries)
	if err != nil {
		logger.Error(err, "cannot access shortcut target")
		if !google.IsAccessDenied(err) {
			s.result.markIncomplete()
			record.Status = StatusError
			record.Reason = ReasonTargetFailed
			s.result.appendRecord(record)
			return
		}
		// The listing's copy of the target MIME type can be stale, but it
		// is all there is for a target that cannot be read.
		if item.ShortcutDetails.TargetMimeType == folderMimeType {
			s.result.appendInaccessibleShortcutFolder(
				InaccessibleShortcutFolder{
					ShortcutFileID: item.Id,
					TargetFolderID: targetID,
					RootFolderID:   s.rootFolderID,
				})
		} else {
			s.result.appendInaccessibleShortcutFile(
				InaccessibleShortcutFile{
					ShortcutFileID: item.Id,
					TargetFileID:   targetID,
					RootFolderID:   s.rootFolderID,
				})
		}
		record.Status = StatusInaccessible
		record.Reason = ReasonTargetDenied
		s.result.appendRecord(record)
		return
	}

	// Listings leave out trashed items, but a direct get still returns them.
	if target.Trashed {
		record.Status = StatusSkipped
		record.Reason = ReasonTargetTrashed
		s.result.appendRecord(record)
		return
	}

	record.Status = StatusSuccessful
	s.result.appendRecord(record)

	if target.MimeType == folderMimeType {
		logger.Info("following shortcut to folder", "targetName", target.Name)
		shortcutID := item.Id
		// The shortcut's own name, since that is where it sits in the tree.
		c.crawlCollectEntries(s, target, parentFolderID, parentFolderName,
			path.Join(parentFolderPath, item.Name), &shortcutID)
		return
	}

	s.result.appendRecord(buildCrawlRecord(
		target, parentFolderID, parentFolderName, parentFolderPath, s.rootFolderID))
	logger.Info("recorded shortcut target file", "targetName", target.Name)
}

// buildCrawlRecord creates a CrawlRecord from a Drive file.
func buildCrawlRecord(
	file *drive.File,
	parentFolderID, parentFolderName, parentFolderPath, rootFolderID string,
) CrawlRecord {
	owner := ""
	if len(file.Owners) > 0 {
		owner = file.Owners[0].EmailAddress
	}
	return CrawlRecord{
		Kind:             KindFile,
		FileID:           file.Id,
		FileName:         file.Name,
		MimeType:         file.MimeType,
		CreatedAt:        file.CreatedTime,
		UpdatedAt:        file.ModifiedTime,
		Owner:            owner,
		FileSize:         file.Size,
		RootFolderID:     rootFolderID,
		ParentFolderID:   parentFolderID,
		ParentFolderName: parentFolderName,
		FolderPath:       parentFolderPath,
		Status:           StatusSuccessful,
	}
}

// Thread-safe append methods for CrawlResult

func (r *CrawlResult) appendRecord(record CrawlRecord) {
	r.mu.Lock()
	r.Records = append(r.Records, record)
	r.mu.Unlock()
}

func (r *CrawlResult) markIncomplete() {
	r.mu.Lock()
	r.Incomplete = true
	r.mu.Unlock()
}

// appendInaccessibleFolder files a folder that could not be listed under the
// shortcut that led to it, if any.
func (r *CrawlResult) appendInaccessibleFolder(
	rootFolderID string,
	folder *drive.File,
	fromShortcutID *string,
) {
	if fromShortcutID != nil {
		r.appendInaccessibleShortcutFolder(InaccessibleShortcutFolder{
			ShortcutFileID: *fromShortcutID,
			TargetFolderID: folder.Id,
			RootFolderID:   rootFolderID,
		})
		return
	}
	r.mu.Lock()
	r.InaccessibleItems.Folders = append(r.InaccessibleItems.Folders, InaccessibleFolder{
		FolderID:     folder.Id,
		FolderName:   folder.Name,
		RootFolderID: rootFolderID,
	})
	r.mu.Unlock()
}

func (r *CrawlResult) appendInaccessibleShortcutFolder(
	item InaccessibleShortcutFolder,
) {
	r.mu.Lock()
	r.InaccessibleItems.ShortcutTargetFolders = append(
		r.InaccessibleItems.ShortcutTargetFolders, item)
	r.mu.Unlock()
}

func (r *CrawlResult) appendInaccessibleShortcutFile(
	item InaccessibleShortcutFile,
) {
	r.mu.Lock()
	r.InaccessibleItems.ShortcutTargetFiles = append(
		r.InaccessibleItems.ShortcutTargetFiles, item)
	r.mu.Unlock()
}
