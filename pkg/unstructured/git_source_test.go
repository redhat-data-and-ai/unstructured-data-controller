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
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redhat-data-and-ai/unstructured-data-controller/api/v1alpha1"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gitclient"
)

const testGitOutputDir = "pipelines/p/stages/crawl/repo"

func newGitTestSource() *GitSource {
	return &GitSource{
		OutputDir:       testGitOutputDir,
		RepoURL:         "https://gitlab.example.com/group/repo.git",
		RepoSlug:        "repo",
		Revision:        "main",
		Provider:        v1alpha1.GitProviderGitLab,
		ConcurrentFiles: 4,
	}
}

func twoGitEntries() []gitclient.FileEntry {
	return []gitclient.FileEntry{
		{Path: "docs/a.md", Hash: "hash-a", Content: []byte("alpha")},
		{Path: "docs/b.md", Hash: "hash-b", Content: []byte("beta")},
	}
}

func TestGitStoreEntriesStoresNewFilesWithMetadata(t *testing.T) {
	store := newMemStore()

	stored, err := newGitTestSource().storeEntries(context.Background(), store, twoGitEntries())

	require.NoError(t, err)
	assert.Equal(t, []string{"repo/docs/a.md", "repo/docs/b.md"}, filePaths(stored))
	assert.Equal(t, "alpha", string(store.files[testGitOutputDir+"/docs/a.md"]))
	assert.Equal(t, RawFileMetadata{
		FilePath:   "repo/docs/a.md",
		UID:        "hash-a",
		FileName:   "a.md",
		FileURL:    "https://gitlab.example.com/group/repo/-/blob/main/docs/a.md",
		SourceType: "git",
	}, readRawMetadata(t, store, testGitOutputDir+"/docs/a.md"))
}

func TestGitStoreEntriesSkipsUnchangedFiles(t *testing.T) {
	source := newGitTestSource()
	store := newMemStore()
	_, err := source.storeEntries(context.Background(), store, twoGitEntries())
	require.NoError(t, err)
	storesAfterFirst := store.storeCount()

	stored, err := source.storeEntries(context.Background(), store, twoGitEntries())

	require.NoError(t, err)
	assert.Empty(t, stored)
	assert.Equal(t, storesAfterFirst, store.storeCount())
}

func TestGitStoreEntriesRewritesOnlyMetadataOnNewRevision(t *testing.T) {
	source := newGitTestSource()
	store := newMemStore()
	_, err := source.storeEntries(context.Background(), store, twoGitEntries())
	require.NoError(t, err)
	storesAfterFirst := store.storeCount()
	source.Revision = "v2"

	stored, err := source.storeEntries(context.Background(), store, twoGitEntries())

	require.NoError(t, err)
	assert.Len(t, stored, 2, "a metadata-only rewrite still counts as stored")
	assert.Equal(t, storesAfterFirst+2, store.storeCount(), "only the two metadata files must be rewritten")
	assert.Equal(t, "https://gitlab.example.com/group/repo/-/blob/v2/docs/a.md",
		readRawMetadata(t, store, testGitOutputDir+"/docs/a.md").FileURL)
}

func TestGitStoreEntriesDeletesFilesRemovedFromRepo(t *testing.T) {
	source := newGitTestSource()
	store := newMemStore()
	_, err := source.storeEntries(context.Background(), store, twoGitEntries())
	require.NoError(t, err)

	_, err = source.storeEntries(context.Background(), store, twoGitEntries()[:1])

	require.NoError(t, err)
	assert.NotContains(t, store.files, testGitOutputDir+"/docs/b.md")
	assert.NotContains(t, store.files, MetadataPath(testGitOutputDir+"/docs/b.md"))
	assert.Contains(t, store.files, testGitOutputDir+"/docs/a.md")
	assert.Contains(t, store.files, MetadataPath(testGitOutputDir+"/docs/a.md"))
}

func TestGitStoreEntriesReportsFailedFileAndStoresTheRest(t *testing.T) {
	store := newMemStore()
	store.storeErr = errors.New("put refused")
	store.failPrefix = testGitOutputDir + "/docs/b.md"

	stored, err := newGitTestSource().storeEntries(context.Background(), store, twoGitEntries())

	require.ErrorContains(t, err,
		"file: docs/b.md, error: failed to store file "+testGitOutputDir+"/docs/b.md: put refused")
	assert.Equal(t, []string{"repo/docs/a.md"}, filePaths(stored), "a failure must not stop the other files")
	assert.Contains(t, store.files, testGitOutputDir+"/docs/a.md")
}

func TestGitStoreEntriesFailsWhenFilestoreCannotBeListed(t *testing.T) {
	errList := errors.New("filestore unreachable")
	store := newMemStore()
	store.listErr = errList

	stored, err := newGitTestSource().storeEntries(context.Background(), store, twoGitEntries())

	require.ErrorIs(t, err, errList)
	require.ErrorContains(t, err, "listing filestore path "+testGitOutputDir)
	assert.Nil(t, stored)
	assert.Zero(t, store.storeCount(), "nothing must be stored without knowing what is stored already")
}

func TestGitStoreEntriesHonoursConcurrencyLimit(t *testing.T) {
	for _, tt := range concurrencyTests {
		t.Run(tt.name, func(t *testing.T) {
			names := []string{"a", "b", "c", "d", "e", "f", "g", "h"}
			entries := make([]gitclient.FileEntry, 0, len(names))
			for _, name := range names {
				entries = append(entries, gitclient.FileEntry{Path: name + ".md", Hash: name, Content: []byte(name)})
			}
			source := newGitTestSource()
			source.ConcurrentFiles = tt.limit
			store := &trackingStore{memStore: newMemStore()}

			stored, err := source.storeEntries(context.Background(), store, entries)

			require.NoError(t, err)
			assert.Len(t, stored, len(entries))
			assert.LessOrEqual(t, store.peak.Load(), tt.maxPeak)
			assert.GreaterOrEqual(t, store.peak.Load(), tt.minPeak)
		})
	}
}
