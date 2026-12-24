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
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"path"
	"strings"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/redhat-data-and-ai/unstructured-data-controller/api/v1alpha1"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/filestore"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gitclient"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/pathfilter"
)

type GitSource struct {
	GitClient   *gitclient.Client
	Filter      *pathfilter.Filter
	FileFormats []string
	OutputDir   string
	CommitSHA   string
	RepoURL     string
	RepoSlug    string
	Revision    string
	Provider    v1alpha1.GitProvider
	// Progress, when set, is called each time a file is stored.
	Progress ProgressFunc

	// FilePool is shared with every other crawl and bounds the files they sync
	// at once between them, though each crawl can always sync one. Nil means
	// one file at a time.
	FilePool *FilePool

	// fileTimeout is defaultFileTimeout unless a test lowers it.
	fileTimeout time.Duration
}

func (g *GitSource) SyncFilesToFilestore(ctx context.Context, fs *filestore.FileStore) ([]RawFileMetadata, error) {
	logger := log.FromContext(ctx)
	logger.Info("cloning git repo and walking files",
		"fileFormats", g.FileFormats)

	entries, err := g.GitClient.CloneAndWalk(ctx, g.Filter, g.FileFormats)
	if err != nil {
		return nil, fmt.Errorf("git clone and walk failed: %w", err)
	}

	logger.Info("discovered files from git repo", "count", len(entries))
	return g.storeEntries(ctx, fs, entries)
}

// storeEntries stores the walked files, deletes stored files no longer in the
// repo, and returns the files stored even when some failed.
func (g *GitSource) storeEntries(
	ctx context.Context, store pruningStore, entries []gitclient.FileEntry,
) ([]RawFileMetadata, error) {
	logger := log.FromContext(ctx)

	// One listing replaces an existence check per file and also finds what to delete.
	localFiles, err := store.ListFilesInPath(ctx, DirPrefix(g.OutputDir))
	if err != nil {
		return nil, fmt.Errorf("listing filestore path %s: %w", DirPrefix(g.OutputDir), err)
	}
	storedPaths := make(map[string]bool, len(localFiles))
	for _, localFilePath := range localFiles {
		storedPaths[localFilePath] = true
	}

	sourceFileMap := map[string]bool{}
	toStore := make([]gitclient.FileEntry, 0, len(entries))
	for _, entry := range entries {
		if int64(len(entry.Content)) > maxFileSize {
			logger.Info("WARNING: skipping file exceeding max file size limit",
				"path", entry.Path, "sizeMB", len(entry.Content)/(1<<20))
			continue
		}
		sourceFileMap[path.Join(g.OutputDir, entry.Path)] = true
		toStore = append(toStore, entry)
	}

	storeEntry := func(fileCtx context.Context, entry gitclient.FileEntry) (*RawFileMetadata, error) {
		file := RawFileMetadata{
			FilePath:   path.Join(g.RepoSlug, entry.Path),
			UID:        entry.Hash,
			FileName:   path.Base(entry.Path),
			FileURL:    g.fileURL(entry.Path),
			SourceType: "git",
		}
		stored, err := g.storeFile(fileCtx, store, path.Join(g.OutputDir, entry.Path), &file, entry.Content, storedPaths)
		if err != nil {
			logger.Error(err, "failed to store git file", "path", entry.Path)
			return nil, err
		}
		if !stored {
			return nil, nil
		}
		logger.Info("stored git file", "path", entry.Path)
		g.Progress.report(1)
		return &file, nil
	}
	entryPath := func(entry gitclient.FileEntry) string { return entry.Path }
	storedFiles, errorList := storeAll(ctx, g.FilePool, g.fileTimeout, toStore, entryPath, storeEntry)
	if ctx.Err() != nil {
		return storedFiles, stoppedError(ctx, g.OutputDir, errorList)
	}

	for _, localFilePath := range localFiles {
		rawFilePath := localFilePath
		if trimmed, ok := strings.CutSuffix(localFilePath, ".json"); ok {
			rawFilePath = trimmed
		}
		if _, exists := sourceFileMap[rawFilePath]; !exists {
			logger.Info("file no longer in git repo, deleting from filestore", "file", localFilePath)
			if err := store.Delete(ctx, localFilePath); err != nil {
				logger.Error(err, "failed to delete file from filestore", "file", localFilePath)
				errorList[localFilePath] = err
			}
		}
	}

	if err := errorListError(errorList); err != nil {
		return storedFiles, err
	}

	return storedFiles, nil
}

// DirPrefix returns dir ending in exactly one slash, so listing it does not
// also match a sibling such as "docs-v2" for "docs".
func DirPrefix(dir string) string {
	return strings.TrimSuffix(dir, "/") + "/"
}

// fileURL links to a file on its host, or is empty for a host whose link
// format is not known.
func (g *GitSource) fileURL(filePath string) string {
	if g.Provider != v1alpha1.GitProviderGitLab {
		return ""
	}
	repoURL, err := url.Parse(g.RepoURL)
	if err != nil || (repoURL.Scheme != "http" && repoURL.Scheme != "https") {
		return ""
	}
	// Credentials in the repo URL must not reach file metadata, which pipeline readers see.
	repoURL.User = nil
	repoPath := strings.TrimSuffix(strings.TrimSuffix(repoURL.String(), "/"), ".git")
	return fmt.Sprintf("%s/-/blob/%s/%s", repoPath, escapePath(g.Revision), escapePath(filePath))
}

func (*GitSource) storeFile(
	ctx context.Context, store objectStore, storagePath string, file *RawFileMetadata, content []byte,
	storedPaths map[string]bool,
) (bool, error) {
	logger := log.FromContext(ctx)
	metadataPath := MetadataPath(storagePath)

	contentChanged := true
	if storedPaths[storagePath] && storedPaths[metadataPath] {
		metadata, err := store.Retrieve(ctx, metadataPath)
		if err != nil {
			return false, err
		}
		var existingFile RawFileMetadata
		if err := json.Unmarshal(metadata, &existingFile); err != nil {
			return false, err
		}
		if existingFile == *file {
			logger.V(1).Info("git file unchanged, skipping", "file", storagePath)
			return false, nil
		}
		// Same content under another revision still needs its metadata
		// refreshed, since the file URL names the revision.
		contentChanged = existingFile.UID != file.UID
	}

	if contentChanged {
		if err := store.Store(ctx, storagePath, content); err != nil {
			return false, fmt.Errorf("failed to store file %s: %w", storagePath, err)
		}
	}

	metadataData, err := json.Marshal(file)
	if err != nil {
		return false, fmt.Errorf("failed to marshal metadata for %s: %w", storagePath, err)
	}
	if err := store.Store(ctx, metadataPath, metadataData); err != nil {
		return false, fmt.Errorf("failed to store metadata for %s: %w", storagePath, err)
	}

	// A metadata-only rewrite still has to be synced downstream, so it counts as stored.
	return true, nil
}
