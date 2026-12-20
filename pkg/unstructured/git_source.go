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
	"errors"
	"fmt"
	"net/url"
	"path"
	"strings"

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

// storeEntries stores entries, deletes stored files no longer among them, and
// returns the files whose content or metadata was written.
func (g *GitSource) storeEntries(
	ctx context.Context, fs pruningStore, entries []gitclient.FileEntry,
) ([]RawFileMetadata, error) {
	logger := log.FromContext(ctx)

	var storedFiles []RawFileMetadata
	errorList := map[string]error{}
	sourceFileMap := map[string]bool{}

	for _, entry := range entries {
		if int64(len(entry.Content)) > maxFileSize {
			logger.Info("WARNING: skipping file exceeding max file size limit",
				"path", entry.Path, "sizeMB", len(entry.Content)/(1<<20))
			continue
		}

		storagePath := path.Join(g.OutputDir, entry.Path)
		sourceFileMap[storagePath] = true

		file := RawFileMetadata{
			FilePath:   path.Join(g.RepoSlug, entry.Path),
			UID:        entry.Hash,
			FileName:   path.Base(entry.Path),
			FileURL:    g.fileURL(entry.Path),
			SourceType: "git",
		}

		stored, err := g.storeFile(ctx, fs, storagePath, &file, entry.Content)
		if err != nil {
			logger.Error(err, "failed to store git file", "path", entry.Path)
			errorList[entry.Path] = err
			continue
		}
		if stored {
			logger.Info("stored git file", "path", entry.Path)
			storedFiles = append(storedFiles, file)
			g.Progress.report(1)
		}
	}

	localFiles, err := fs.ListFilesInPath(ctx, g.OutputDir)
	if err != nil {
		logger.Error(err, "failed to list files in filestore for gc", "outputDir", g.OutputDir)
	} else {
		for _, localFilePath := range localFiles {
			rawFilePath := localFilePath
			if trimmed, ok := strings.CutSuffix(localFilePath, ".json"); ok {
				rawFilePath = trimmed
			}
			if _, exists := sourceFileMap[rawFilePath]; !exists {
				logger.Info("file no longer in git repo, deleting from filestore", "file", localFilePath)
				if err := fs.Delete(ctx, localFilePath); err != nil {
					logger.Error(err, "failed to delete file from filestore", "file", localFilePath)
					errorList[localFilePath] = err
				}
			}
		}
	}

	errorMessage := ""
	for filePath, err := range errorList {
		errorMessage += fmt.Sprintf("file: %s, error: %v\n", filePath, err)
	}
	if len(errorMessage) > 0 {
		return storedFiles, errors.New(errorMessage)
	}

	return storedFiles, nil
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
	ctx context.Context, fs objectStore, storagePath string, file *RawFileMetadata, content []byte,
) (bool, error) {
	logger := log.FromContext(ctx)
	metadataPath := MetadataPath(storagePath)

	fileExists, err := fs.Exists(ctx, storagePath)
	if err != nil {
		return false, err
	}

	metadataExists, err := fs.Exists(ctx, metadataPath)
	if err != nil {
		return false, err
	}

	contentChanged := true
	if fileExists && metadataExists {
		metadata, err := fs.Retrieve(ctx, metadataPath)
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
		if err := fs.Store(ctx, storagePath, content); err != nil {
			return false, fmt.Errorf("failed to store file %s: %w", storagePath, err)
		}
	}

	metadataData, err := json.Marshal(file)
	if err != nil {
		return false, fmt.Errorf("failed to marshal metadata for %s: %w", storagePath, err)
	}
	if err := fs.Store(ctx, metadataPath, metadataData); err != nil {
		return false, fmt.Errorf("failed to store metadata for %s: %w", storagePath, err)
	}

	// A metadata-only rewrite still has to be synced downstream, so it counts as stored.
	return true, nil
}
