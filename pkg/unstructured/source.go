/*
Copyright 2025.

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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"golang.org/x/sync/errgroup"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/awsclienthandler"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/filestore"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive/google"
)

const maxFileSize int64 = 128 << 20 // 128 MB — Snowflake external stage limit

type DataSource interface {
	// SyncFilesToFilestore will store all files from the source to the filestore and return the list of file paths
	SyncFilesToFilestore(ctx context.Context, fs *filestore.FileStore) ([]RawFileMetadata, error)
}

// ProgressFunc is told how many more items a running sync has written to the
// filestore. A source may call it from several goroutines at once.
type ProgressFunc func(count int)

// report calls f, doing nothing when f is nil or there is nothing to report.
func (f ProgressFunc) report(count int) {
	if f == nil || count <= 0 {
		return
	}
	f(count)
}

// pruningStore is an objectStore that a source mirroring upstream deletions
// can also delete from.
type pruningStore interface {
	objectStore
	Delete(ctx context.Context, filePath string) error
}

// defaultFileTimeout bounds one file's sync, long enough to move a maxFileSize
// file, so a stalled transfer fails that file and frees its slot.
const defaultFileTimeout = 10 * time.Minute

// storeAll calls storeOne for every item as one crawl joined to pool (one at a
// time when pool is nil), each limited to timeout (defaultFileTimeout when
// zero). It returns the files stored and each failure, a panic included,
// keyed by filePath(item). Once ctx is done it starts no more and waits for
// those already running.
// Not errgroup: one file failing must not stop the rest, so there is no first error to return.
func storeAll[T any](
	ctx context.Context, pool *FilePool, timeout time.Duration, items []T, filePath func(T) string,
	storeOne func(context.Context, T) (stored *RawFileMetadata, err error),
) ([]RawFileMetadata, map[string]error) {
	if pool == nil {
		pool = NewFilePool(1)
	}
	slots := pool.Join()
	if timeout <= 0 {
		timeout = defaultFileTimeout
	}
	var mu sync.Mutex
	storedFiles := []RawFileMetadata{}
	errorList := map[string]error{}

	var workers sync.WaitGroup
	for _, item := range items {
		// Fails only once ctx is done.
		if err := slots.Acquire(ctx); err != nil {
			break
		}
		workers.Go(func() {
			defer slots.Release()
			fileCtx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			stored, err := storeRecovering(fileCtx, storeOne, item)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errorList[filePath(item)] = err
				return
			}
			if stored != nil {
				storedFiles = append(storedFiles, *stored)
			}
		})
	}
	workers.Wait()
	return storedFiles, errorList
}

// storeRecovering calls storeOne, turning a panic into an error: workers run
// outside controller-runtime's panic recovery, so one would crash the manager.
func storeRecovering[T any](
	ctx context.Context, storeOne func(context.Context, T) (*RawFileMetadata, error), item T,
) (stored *RawFileMetadata, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			stored, err = nil, fmt.Errorf("panic while storing file: %v", recovered)
		}
	}()
	return storeOne(ctx, item)
}

// errorListError reports every failure in errorList, or nil for none.
func errorListError(errorList map[string]error) error {
	errorMessage := ""
	for filePath, err := range errorList {
		errorMessage += fmt.Sprintf("file: %s, error: %v\n", filePath, err)
	}
	if len(errorMessage) > 0 {
		return errors.New(errorMessage)
	}
	return nil
}

// stoppedError is returned when ctx ends a sync before its deletion pass,
// together with the failures collected until then.
func stoppedError(ctx context.Context, outputDir string, errorList map[string]error) error {
	return errors.Join(fmt.Errorf("syncing %s stopped: %w", outputDir, ctx.Err()), errorListError(errorList))
}

type S3BucketSource struct {
	S3Client  *s3.Client
	Bucket    string
	Prefix    string
	OutputDir string
	// Progress, when set, is called each time a file is stored.
	Progress ProgressFunc
	// FilePool is shared with every other crawl and bounds the files they sync
	// at once between them, though each crawl can always sync one. Nil means
	// one file at a time.
	FilePool *FilePool

	// fileTimeout is defaultFileTimeout unless a test lowers it.
	fileTimeout time.Duration
}

// s3Object is a listed object to sync and the file it is stored as.
type s3Object struct {
	key  string
	file RawFileMetadata
}

func (s *S3BucketSource) SyncFilesToFilestore(ctx context.Context, fs *filestore.FileStore) ([]RawFileMetadata, error) {
	return s.sync(ctx, fs)
}

func (s *S3BucketSource) sync(ctx context.Context, store pruningStore) ([]RawFileMetadata, error) {
	logger := log.FromContext(ctx)
	logger.Info("listing objects in prefix", "bucket", s.Bucket, "prefix", s.Prefix)
	objects, err := awsclienthandler.ListObjectsInPrefix(ctx, s.S3Client, s.Bucket, s.Prefix)
	if err != nil {
		return nil, err
	}

	// One listing replaces an existence check per object and also finds what to delete.
	localFiles, err := store.ListFilesInPath(ctx, s.outputPrefix())
	if err != nil {
		return nil, fmt.Errorf("listing filestore path %s: %w", s.outputPrefix(), err)
	}
	storedPaths := make(map[string]bool, len(localFiles))
	for _, localFilePath := range localFiles {
		storedPaths[localFilePath] = true
	}

	toStore := []s3Object{}
	// The index of each filestore path in toStore. Keys that differ only in
	// slashes, like "docs/a.md" and "docs//a.md", share a path and must be stored once.
	pathIndex := map[string]int{}

	for _, object := range objects {
		key := aws.ToString(object.Key)
		// skip S3 folder marker objects (keys ending with "/") — storing these
		// as regular files would block directory creation for real files underneath
		if strings.HasSuffix(key, "/") {
			continue
		}
		size := aws.ToInt64(object.Size)
		if size > maxFileSize {
			logger.Info("WARNING: skipping file exceeding max file size limit",
				"key", key, "sizeMB", size/(1<<20))
			continue
		}
		listed := s3Object{key: key, file: RawFileMetadata{
			FilePath:   s.filestorePath(key),
			UID:        aws.ToString(object.ETag),
			FileName:   path.Base(key),
			FileURL:    s.objectURL(ctx, key),
			SourceType: "s3",
		}}
		index, seen := pathIndex[listed.file.FilePath]
		if !seen {
			pathIndex[listed.file.FilePath] = len(toStore)
			toStore = append(toStore, listed)
			continue
		}
		// Prefer the key the path maps back to; otherwise the first listed wins.
		if key == s.s3Key(listed.file.FilePath) {
			logger.Info("skipping S3 object stored at the same path as another",
				"key", toStore[index].key, "keptKey", key, "file", listed.file.FilePath)
			toStore[index] = listed
			continue
		}
		logger.Info("skipping S3 object stored at the same path as another",
			"key", key, "keptKey", toStore[index].key, "file", listed.file.FilePath)
	}

	storeObject := func(fileCtx context.Context, object s3Object) (*RawFileMetadata, error) {
		logger.Info("storing file", "file", object.file.FilePath)
		stored, err := s.storeFile(fileCtx, store, object, storedPaths)
		if err != nil {
			logger.Error(err, "failed to store file", "file", object.file.FilePath)
			return nil, err
		}
		if !stored {
			return nil, nil
		}
		logger.Info("successfully stored file", "file", object.file.FilePath)
		s.Progress.report(1)
		return &object.file, nil
	}
	objectPath := func(object s3Object) string { return object.file.FilePath }
	storedFiles, errorList := storeAll(ctx, s.FilePool, s.fileTimeout, toStore, objectPath, storeObject)
	if ctx.Err() != nil {
		return nil, stoppedError(ctx, s.outputPrefix(), errorList)
	}

	// logic to delete files and its respective files if the file is removed from upstream bucket
	for _, localFilePath := range localFiles {
		rawFilePath := localFilePath
		if trimmed, ok := strings.CutSuffix(localFilePath, ".json"); ok {
			rawFilePath = trimmed
		}

		if _, exists := pathIndex[rawFilePath]; !exists {
			logger.Info("file or its parent does not exist in the source, deleting from the filestore", "file", localFilePath)
			if err := store.Delete(ctx, localFilePath); err != nil {
				logger.Error(err, "failed to delete file from filestore", "file", localFilePath)
				errorList[localFilePath] = err
			} else {
				logger.Info("successfully deleted file from the filestore", "file", localFilePath)
			}
		}
	}

	if err := errorListError(errorList); err != nil {
		return nil, err
	}

	return storedFiles, nil
}

// storeFile will store the given file to the filestore
// it will make sure that the file is unique by comparing the object's ETag with the file's metadata
func (s *S3BucketSource) storeFile(
	ctx context.Context, store objectStore, object s3Object, storedPaths map[string]bool,
) (bool, error) {
	logger := log.FromContext(ctx)
	file := &object.file
	logger.Info("storing file", "file", file.FilePath)

	filePath := file.FilePath
	metadataPath := MetadataPath(filePath)

	contentChanged := true
	// for a file to exist in the filestore, both, the file and the metadata file must exist
	if storedPaths[filePath] && storedPaths[metadataPath] {
		logger.Info("file and metadata file exist in filestore, checking if they are the same", "file",
			filePath, "metadataFile", metadataPath)

		// then compare the metadata file's ETag with the object's ETag
		metadata, err := store.Retrieve(ctx, metadataPath)
		if err != nil {
			logger.Error(err, "failed to retrieve metadata file from filestore", "file", metadataPath)
			return false, err
		}

		// unmarshal the metadata file into a FileMetadata struct
		var existingFile RawFileMetadata
		err = json.Unmarshal(metadata, &existingFile)
		if err != nil {
			logger.Error(err, "failed to unmarshal metadata file", "file", metadataPath)
			return false, err
		}

		if existingFile == *file {
			// the file and the metadata file are the same, so we can skip storing it
			logger.Info("file and metadata file are the same, skipping ...", "file", filePath)
			return false, nil
		}
		// Unchanged content with older metadata only needs its sidecar rewritten.
		contentChanged = existingFile.UID != file.UID
	}

	if contentChanged {
		// fetch from S3 using the listed key, which filePath may not map back to
		objectOutput, err := awsclienthandler.GetObject(ctx, s.S3Client, s.Bucket, object.key)
		if err != nil {
			logger.Error(err, "failed to get object from S3", "file", filePath)
			return false, err
		}

		data, err := io.ReadAll(objectOutput.Body)
		if err != nil {
			logger.Error(err, "failed to read object from S3", "file", filePath)
			return false, err
		}
		if err = store.Store(ctx, filePath, data); err != nil {
			logger.Error(err, "failed to store file in filestore", "file", filePath)
			return false, err
		}
	}

	metadataData, err := json.Marshal(file)
	if err != nil {
		logger.Error(err, "failed to marshal metadata file", "file", metadataPath)
		return false, err
	}
	if err = store.Store(ctx, metadataPath, metadataData); err != nil {
		logger.Error(err, "failed to store metadata file in filestore", "file", metadataPath)
		return false, err
	}

	logger.Info("successfully stored file and metadata file in filestore", "file", filePath, "metadataFile", metadataPath)
	return true, nil
}

// objectURL links to an object the way the S3 client addresses it, using the
// SDK's own endpoint rules. Empty when no endpoint can be resolved.
func (s *S3BucketSource) objectURL(ctx context.Context, key string) string {
	options := s.S3Client.Options()
	params := s3.EndpointParameters{
		Bucket:         &s.Bucket,
		Endpoint:       options.BaseEndpoint,
		ForcePathStyle: &options.UsePathStyle,
	}
	// Left unset when empty, which would otherwise resolve to "s3..amazonaws.com".
	if options.Region != "" {
		params.Region = &options.Region
	}
	endpoint, err := options.EndpointResolverV2.ResolveEndpoint(ctx, params)
	if err != nil {
		return ""
	}
	// Not url.JoinPath, which would clean a key holding "//" or "..".
	return strings.TrimSuffix(endpoint.URI.String(), "/") + "/" + escapePath(key)
}

func (s *S3BucketSource) outputPrefix() string {
	if s.OutputDir != "" {
		return s.OutputDir
	}
	return s.Prefix
}

// filestorePath remaps an S3 key to the filestore output directory.
func (s *S3BucketSource) filestorePath(s3Key string) string {
	if s.OutputDir == "" {
		return s3Key
	}
	baseName := strings.TrimPrefix(s3Key, s.Prefix)
	return path.Join(s.OutputDir, baseName)
}

// s3Key derives the original S3 key from a filestore path.
func (s *S3BucketSource) s3Key(filestorePath string) string {
	if s.OutputDir == "" {
		return filestorePath
	}
	baseName := strings.TrimPrefix(filestorePath, s.OutputDir)
	return path.Join(s.Prefix, baseName)
}

type FailedRootFolder struct {
	FolderID string
	Error    string
}

// DriveClient is what GDriveSource needs from Google Drive.
type DriveClient interface {
	CrawlFolder(
		ctx context.Context, rootFolderID string, skipFolderNames []string, maxRetries int,
	) (*gdrive.CrawlResult, error)
	DownloadFile(ctx context.Context, fileID string, maxRetries int) (io.ReadCloser, error)
	GetFilePermissions(ctx context.Context, fileID string, maxRetries int) ([]gdrive.Permission, []string, error)
	Close()
}

// objectStore is the part of the filestore GDriveSource uses.
type objectStore interface {
	Store(ctx context.Context, filePath string, data []byte) error
	Retrieve(ctx context.Context, filePath string) ([]byte, error)
	Exists(ctx context.Context, filePath string) (bool, error)
	ListFilesInPath(ctx context.Context, prefix string) ([]string, error)
}

var errAllRootsFailed = errors.New(
	"all configured root folders are inaccessible (the pipeline's Google account may lack access)")

// errTooLarge means a download went past maxFileSize.
var errTooLarge = errors.New("file exceeds the max file size limit")

// GDriveSource implements DataSource for Google Drive folders.
//
// Every crawled file, folder and shortcut gets a DriveItemRecord. Nothing is
// deleted: an item that disappears is marked deleted, or inaccessible if
// Drive refused it, once it has been absent for missedCrawlLimit crawls, and
// its permissions are then withdrawn.
type GDriveSource struct {
	GDriveClient        DriveClient
	FolderIDs           []string
	SkipFolderNames     []string
	MaxRetries          int
	ConcurrentFolders   int
	ConcurrentDownloads int
	OutputDir           string
	FailedRootFolders   []FailedRootFolder
	// MetadataWritten counts the item records and permission files the last
	// sync wrote.
	MetadataWritten int
	// Progress, when set, is called as each item is synced, with the counts
	// that go into the returned files and MetadataWritten.
	Progress ProgressFunc

	// now is time.Now unless a test replaces it.
	now func() time.Time
	// sizeLimit is maxFileSize unless a test lowers it.
	sizeLimit int64
}

// Close releases resources held by the underlying clients.
func (g *GDriveSource) Close() {
	g.GDriveClient.Close()
}

// driveCrawl is the merged outcome of crawling every root folder.
type driveCrawl struct {
	// items holds one record per Drive ID, in crawl order.
	items []gdrive.CrawlRecord
	seen  map[string]bool
	// deniedRoots and incompleteRoots hold roots Drive refused, and roots
	// that could not be read in full for any other reason.
	deniedRoots     map[string]bool
	incompleteRoots map[string]bool
	// deniedTargets holds the targets of shortcuts Drive refused.
	deniedTargets map[string]bool
}

// SyncFilesToFilestore crawls the configured folders, stores the content and
// permissions of every downloadable file and a record for every item, and
// returns the files whose content is stored. Per-item Drive failures are
// recorded on the item rather than returned; the error reports filestore
// failures, and every root folder failing.
func (g *GDriveSource) SyncFilesToFilestore(ctx context.Context, fs *filestore.FileStore) ([]RawFileMetadata, error) {
	return g.sync(ctx, fs)
}

func (g *GDriveSource) sync(ctx context.Context, store objectStore) ([]RawFileMetadata, error) {
	logger := log.FromContext(ctx)
	if g.now == nil {
		g.now = time.Now
	}
	if g.sizeLimit == 0 {
		g.sizeLimit = maxFileSize
	}
	g.FailedRootFolders = nil
	g.MetadataWritten = 0

	crawl := g.crawlRoots(ctx)

	// Listed before the items are written, so it holds only what earlier
	// crawls left behind.
	storedPaths, err := store.ListFilesInPath(ctx, g.OutputDir)
	if err != nil {
		return nil, fmt.Errorf("listing %s: %w", g.OutputDir, err)
	}

	logger.Info("gdrive crawl complete, syncing items",
		"items", len(crawl.items),
		"concurrentDownloads", g.ConcurrentDownloads,
	)

	var mu sync.Mutex
	var storedFiles []RawFileMetadata
	var errs []error
	itemGroup, _ := errgroup.WithContext(ctx)
	itemGroup.SetLimit(g.ConcurrentDownloads)
	for _, item := range crawl.items {
		itemGroup.Go(func() error {
			deniedRoot := crawl.deniedRoots[item.FileID] && item.Status != gdrive.StatusSuccessful
			stored, written, err := g.syncItem(ctx, store, item, deniedRoot)
			itemsWritten := written
			mu.Lock()
			g.MetadataWritten += written
			if err != nil {
				errs = append(errs, err)
			}
			if stored != nil {
				storedFiles = append(storedFiles, *stored)
				itemsWritten++
			}
			mu.Unlock()
			g.Progress.report(itemsWritten)
			return nil
		})
	}
	_ = itemGroup.Wait()

	written, err := g.markAbsentItems(ctx, store, crawl, storedPaths)
	g.MetadataWritten += written
	g.Progress.report(written)
	if err != nil {
		errs = append(errs, err)
	}

	if len(g.FailedRootFolders) == len(g.FolderIDs) {
		errs = append(errs, errAllRootsFailed)
	}
	return storedFiles, errors.Join(errs...)
}

// crawlRoots crawls every root folder concurrently and merges the results.
func (g *GDriveSource) crawlRoots(ctx context.Context) *driveCrawl {
	logger := log.FromContext(ctx)
	logger.Info("starting gdrive folder crawl",
		"folderCount", len(g.FolderIDs),
		"concurrentFolders", g.ConcurrentFolders,
	)

	type folderResult struct {
		result *gdrive.CrawlResult
		err    error
	}
	results := make([]folderResult, len(g.FolderIDs))
	crawlGroup, _ := errgroup.WithContext(ctx)
	crawlGroup.SetLimit(g.ConcurrentFolders)
	for i, folderID := range g.FolderIDs {
		crawlGroup.Go(func() error {
			crawlRes, crawlErr := g.GDriveClient.CrawlFolder(
				ctx, folderID, g.SkipFolderNames, g.MaxRetries)
			results[i] = folderResult{result: crawlRes, err: crawlErr}
			return nil
		})
	}
	_ = crawlGroup.Wait()

	crawl := &driveCrawl{
		seen:            map[string]bool{},
		deniedRoots:     map[string]bool{},
		incompleteRoots: map[string]bool{},
		deniedTargets:   map[string]bool{},
	}
	position := map[string]int{}
	add := func(record gdrive.CrawlRecord) {
		if i, ok := position[record.FileID]; ok {
			// The same item under two roots: a successful sighting wins.
			if crawl.items[i].Status != gdrive.StatusSuccessful && record.Status == gdrive.StatusSuccessful {
				crawl.items[i] = record
			}
			return
		}
		position[record.FileID] = len(crawl.items)
		crawl.items = append(crawl.items, record)
		crawl.seen[record.FileID] = true
	}

	for i, r := range results {
		folderID := g.FolderIDs[i]
		if r.err != nil {
			logger.Error(r.err, "folder crawl failed", "folderID", folderID)
			g.FailedRootFolders = append(g.FailedRootFolders, FailedRootFolder{
				FolderID: folderID,
				Error:    r.err.Error(),
			})
			if !google.IsAccessDenied(r.err) {
				crawl.incompleteRoots[folderID] = true
				continue
			}
			crawl.deniedRoots[folderID] = true
			add(gdrive.CrawlRecord{
				Kind:         gdrive.KindFolder,
				FileID:       folderID,
				MimeType:     "application/vnd.google-apps.folder",
				RootFolderID: folderID,
				Status:       gdrive.StatusInaccessible,
				Reason:       gdrive.ReasonFolderDenied,
			})
			continue
		}
		if r.result.Incomplete {
			crawl.incompleteRoots[folderID] = true
		}
		for _, record := range r.result.Records {
			add(record)
			if record.Status != gdrive.StatusInaccessible {
				continue
			}
			if record.FileID == folderID {
				// A limited-access root: visible, but its contents are refused.
				crawl.deniedRoots[folderID] = true
			} else if record.Kind == gdrive.KindShortcut {
				crawl.deniedTargets[record.ShortcutTargetID] = true
			}
		}
	}
	return crawl
}

// syncItem stores one crawled item's content, permissions and record. It
// returns the file's metadata if its content is stored, how many files it
// wrote, and an error only for a filestore failure.
func (g *GDriveSource) syncItem(
	ctx context.Context, store objectStore, item gdrive.CrawlRecord, deniedRoot bool,
) (*RawFileMetadata, int, error) {
	logger := log.FromContext(ctx).WithValues("fileID", item.FileID, "kind", item.Kind)

	// IDs become path segments and URLs.
	if !gdrive.ValidID(item.FileID) {
		logger.Info("skipping item with an invalid Drive ID")
		return nil, 0, nil
	}

	recordPath := driveRecordPath(g.OutputDir, item)
	previous, previousData, err := readDriveRecord(ctx, store, recordPath)
	if errors.Is(err, errNotARecord) {
		// Another version's content sits where the record belongs; leave it
		// rather than overwrite it, but keep the item's permissions current.
		logger.Info("record path holds other content, refreshing permissions only", "path", recordPath)
		scratch := newDriveItemRecord(item)
		permissions, err := g.permissionsFor(ctx, item, &scratch, deniedRoot)
		if err != nil || permissions == nil {
			return nil, 0, err
		}
		written, err := g.storePermissions(ctx, store, item.FileID, permissions)
		return nil, written, err
	}
	if err != nil {
		return nil, 0, err
	}

	record := newDriveItemRecord(item)
	if previous != nil {
		// Content stored earlier stays referenced unless replaced below.
		record.FilePath, record.UID = previous.FilePath, previous.UID
		// A root Drive refuses comes back without its name.
		if record.FileName == "" {
			record.FileName = previous.FileName
		}
	}

	permissions, err := g.permissionsFor(ctx, item, &record, deniedRoot)
	if err != nil {
		return nil, 0, err
	}

	// New content is only fetched once its permissions are known, so it is
	// never published under the previous revision's permissions.
	// An export can be far larger than the size Drive reports, so remember a
	// revision found too large instead of downloading it on every crawl.
	knownTooLarge := previous != nil && previous.ModifiedTime == item.UpdatedAt &&
		previous.Error == gdrive.StatusSkipped+": "+reasonTooLarge
	if knownTooLarge {
		record.setStatus(gdrive.StatusSkipped, reasonTooLarge)
	}

	var stored *RawFileMetadata
	if item.Kind == gdrive.KindFile && item.Status == gdrive.StatusSuccessful && permissions != nil && !knownTooLarge {
		if stored, err = g.syncContent(ctx, store, item, &record); err != nil {
			return nil, 0, err
		}
	}

	// The record is written before the permission file, so any permissions
	// granted have a record a later crawl can use to withdraw them.
	written := 0
	data, err := json.Marshal(record)
	if err != nil {
		return nil, written, fmt.Errorf("marshalling record for %s: %w", item.FileID, err)
	}
	recordWritten, err := storeIfChanged(ctx, store, recordPath, data, previousData)
	if err != nil {
		return nil, written, err
	}
	if recordWritten {
		written++
	}

	if permissions != nil {
		permissionsWritten, err := g.storePermissions(ctx, store, item.FileID, permissions)
		written += permissionsWritten
		if err != nil {
			return nil, written, err
		}
	}
	if record.Status != gdrive.StatusSuccessful {
		logger.Info("recorded item that was not crawled successfully",
			"status", record.Status, "error", record.Error)
	}
	return stored, written, nil
}

// syncContent downloads a file whose stored copy is missing or out of date,
// and updates record with the outcome. It returns the file's metadata if its
// current content is stored, and an error only for a filestore failure.
func (g *GDriveSource) syncContent(
	ctx context.Context, store objectStore, item gdrive.CrawlRecord, record *DriveItemRecord,
) (*RawFileMetadata, error) {
	logger := log.FromContext(ctx).WithValues("fileID", item.FileID, "fileName", item.FileName)

	if item.FileSize > g.sizeLimit {
		record.setStatus(gdrive.StatusSkipped, reasonTooLarge)
		return nil, nil
	}
	if !google.Downloadable(item.MimeType) {
		record.setStatus(gdrive.StatusSkipped, reasonNotDownloadable)
		return nil, nil
	}

	contentPath := driveContentPath(g.OutputDir, item)
	uid := item.FileID + ":" + item.UpdatedAt
	if google.StoredExtension(item.MimeType) == ".xlsx" {
		// An uploaded .xlsx was once stored at this same path as a PDF export,
		// so the marker makes that copy count as changed.
		uid += ":xlsx"
	}
	contentExists, err := store.Exists(ctx, contentPath)
	if err != nil {
		return nil, fmt.Errorf("checking %s: %w", contentPath, err)
	}
	if contentExists && record.UID == uid && record.FilePath == contentPath {
		logger.V(1).Info("gdrive file unchanged, skipping download")
		return &record.RawFileMetadata, nil
	}

	data, err := g.download(ctx, item.FileID)
	if err != nil {
		logger.Error(err, "failed to download gdrive file")
		switch {
		case errors.Is(err, errTooLarge):
			record.setStatus(gdrive.StatusSkipped, reasonTooLarge)
		case errors.Is(err, google.ErrNotDownloadable):
			record.setStatus(gdrive.StatusSkipped, reasonNotDownloadable)
		case google.IsAccessDenied(err):
			record.setStatus(gdrive.StatusInaccessible, reasonDownloadDenied)
		default:
			record.setStatus(gdrive.StatusError, reasonDownloadFailed)
		}
		// Keeping the old uid makes the next crawl try again.
		if !contentExists {
			record.FilePath, record.UID = "", ""
		}
		return nil, nil
	}

	if err := store.Store(ctx, contentPath, data); err != nil {
		return nil, fmt.Errorf("storing file %s: %w", item.FileID, err)
	}
	logger.Info("stored gdrive file")
	record.FilePath, record.UID = contentPath, uid
	return &record.RawFileMetadata, nil
}

// download reads a file's content, failing with errTooLarge past the size
// limit.
func (g *GDriveSource) download(ctx context.Context, fileID string) ([]byte, error) {
	reader, err := g.GDriveClient.DownloadFile(ctx, fileID, g.MaxRetries)
	if err != nil {
		return nil, err
	}
	defer func() { _ = reader.Close() }()

	data, err := io.ReadAll(io.LimitReader(reader, g.sizeLimit+1))
	if err != nil {
		return nil, fmt.Errorf("reading file %s: %w", fileID, err)
	}
	if int64(len(data)) > g.sizeLimit {
		return nil, errTooLarge
	}
	return data, nil
}

// storePermissions writes an item's permission file unless it already holds
// data, and returns how many files it wrote.
func (g *GDriveSource) storePermissions(
	ctx context.Context, store objectStore, fileID string, data []byte,
) (int, error) {
	permissionsPath := drivePermissionsPath(g.OutputDir, fileID)
	previous, err := retrieveIfExists(ctx, store, permissionsPath)
	if err != nil {
		return 0, err
	}
	written, err := storeIfChanged(ctx, store, permissionsPath, data, previous)
	if err != nil || !written {
		return 0, err
	}
	return 1, nil
}

// permissionsFor returns the permission file contents for an item: deny-all
// for a root Drive refused, otherwise the item's ACL. It returns nil when the
// ACL cannot be read, and downgrades a successful record to an error so the
// next crawl retries; the previous permission file is then left in place.
func (g *GDriveSource) permissionsFor(
	ctx context.Context, item gdrive.CrawlRecord, record *DriveItemRecord, deniedRoot bool,
) ([]byte, error) {
	if deniedRoot {
		return denyAllPermissions, nil
	}

	permissions, warnings, err := g.GDriveClient.GetFilePermissions(ctx, item.FileID, g.MaxRetries)
	if err != nil {
		log.FromContext(ctx).Error(err, "failed to get permissions", "fileID", item.FileID)
		if record.Status == gdrive.StatusSuccessful {
			record.setStatus(gdrive.StatusError, reasonPermissionsFailed)
		}
		return nil, nil
	}
	if len(warnings) > 0 {
		log.FromContext(ctx).Info("permission warnings", "fileID", item.FileID, "warnings", warnings)
	}
	if permissions == nil {
		permissions = []gdrive.Permission{}
	}
	data, err := json.Marshal(permissions)
	if err != nil {
		return nil, fmt.Errorf("marshalling permissions for %s: %w", item.FileID, err)
	}
	return data, nil
}

// markAbsentItems advances the record of every stored item this crawl did
// not see, and withdraws the permissions of those absent long enough. It
// returns how many files it wrote.
func (g *GDriveSource) markAbsentItems(
	ctx context.Context, store objectStore, crawl *driveCrawl, storedPaths []string,
) (int, error) {
	logger := log.FromContext(ctx)
	now := g.now()

	pathsByID := map[string][]string{}
	for _, storedPath := range storedPaths {
		if fileID := g.extractFileID(storedPath); fileID != "" && !crawl.seen[fileID] {
			pathsByID[fileID] = append(pathsByID[fileID], storedPath)
		}
	}

	written := 0
	var errs []error
	for _, fileID := range slices.Sorted(maps.Keys(pathsByID)) {
		withdraw := false
		for _, recordPath := range recordPaths(pathsByID[fileID]) {
			record, data, err := readDriveRecord(ctx, store, recordPath)
			if errors.Is(err, errNotARecord) {
				logger.V(1).Info("skipping JSON file that is not a record", "path", recordPath)
				continue
			}
			if err != nil {
				errs = append(errs, err)
				continue
			}
			if record == nil || (record.SourceType == "" && (record.FilePath == "" || record.UID == "")) {
				// A JSON file that is not a record, such as the content of
				// an uploaded .json file whose sidecar is missing. Keys match
				// case-insensitively, so require what only records carry.
				continue
			}
			if record.markAbsent(crawl.absence(fileID, record.RootFolderID), now) {
				withdraw = true
			}
			updated, err := json.Marshal(record)
			if err != nil {
				errs = append(errs, fmt.Errorf("marshalling record for %s: %w", fileID, err))
				continue
			}
			recordWritten, err := storeIfChanged(ctx, store, recordPath, updated, data)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			if recordWritten {
				written++
				logger.Info("updated record of item absent from the source",
					"fileID", fileID, "status", record.Status, "missedCrawls", record.MissedCrawls)
			}
		}
		if !withdraw {
			continue
		}
		permissionsPath := drivePermissionsPath(g.OutputDir, fileID)
		previous, err := retrieveIfExists(ctx, store, permissionsPath)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		permissionsWritten, err := storeIfChanged(ctx, store, permissionsPath, denyAllPermissions, previous)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if permissionsWritten {
			written++
		}
	}
	return written, errors.Join(errs...)
}

// absence says why an item recorded under rootFolderID was not seen.
func (c *driveCrawl) absence(fileID, rootFolderID string) absence {
	switch {
	case c.deniedTargets[fileID] || c.deniedRoots[rootFolderID]:
		return absenceDenied
	case c.incompleteRoots[rootFolderID]:
		return absenceUnknown
	case rootFolderID == "" && len(c.incompleteRoots) > 0:
		// A sidecar from before records carried a root could be anywhere.
		return absenceUnknown
	default:
		return absenceMissing
	}
}

// extractFileID extracts the Google Drive file ID from a filestore
// path like "<outputDir>/<fileID>.pdf" or "<outputDir>/<fileID>.pdf.json".
func (g *GDriveSource) extractFileID(filestorePath string) string {
	rel := strings.TrimPrefix(filestorePath, g.OutputDir)
	rel = strings.TrimPrefix(rel, "/")
	if rel == "" || strings.Contains(rel, "/") {
		return ""
	}
	// Strip .json metadata suffix first, then the file extension
	name := strings.TrimSuffix(rel, ".json")
	fileID := strings.TrimSuffix(name, path.Ext(name))
	if fileID == "" {
		return name
	}
	return fileID
}
