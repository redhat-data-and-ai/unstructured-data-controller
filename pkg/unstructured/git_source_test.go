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
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redhat-data-and-ai/unstructured-data-controller/api/v1alpha1"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gitclient"
)

const testGitOutputDir = "pipelines/p/stages/crawl/repo"

func newGitTestSource() *GitSource {
	return &GitSource{
		OutputDir: testGitOutputDir,
		RepoURL:   "https://gitlab.example.com/group/repo.git",
		RepoSlug:  "repo",
		Revision:  "main",
		Provider:  v1alpha1.GitProviderGitLab,
		FilePool:  NewFilePool(4),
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
			source.FilePool = tt.pool()
			store := newTrackingStore(tt.wantPeak)

			stored, err := source.storeEntries(context.Background(), store, entries)

			require.NoError(t, err)
			assert.Len(t, stored, len(entries))
			assert.Equal(t, tt.wantPeak, store.peak.Load())
			assert.Zero(t, store.violations.Load(), "files started past the limit")
		})
	}
}

// A repo named "docs" must not treat the files of a repo named "docs-v2" as
// its own and delete them.
func TestGitStoreEntriesLeavesASiblingRepoAlone(t *testing.T) {
	store := newMemStore()
	sibling := newGitTestSource()
	sibling.OutputDir, sibling.RepoSlug = "pipelines/p/stages/crawl/docs-v2", "docs-v2"
	_, err := sibling.storeEntries(context.Background(), store, twoGitEntries())
	require.NoError(t, err)
	source := newGitTestSource()
	source.OutputDir, source.RepoSlug = "pipelines/p/stages/crawl/docs", "docs"

	stored, err := source.storeEntries(context.Background(), store, twoGitEntries()[:1])

	require.NoError(t, err)
	assert.Equal(t, []string{"docs/docs/a.md"}, filePaths(stored))
	for _, name := range []string{"docs/a.md", "docs/b.md"} {
		assert.Contains(t, store.files, sibling.OutputDir+"/"+name)
		assert.Contains(t, store.files, MetadataPath(sibling.OutputDir+"/"+name))
	}
}

func TestGitStoreEntriesStopsWhenCancelled(t *testing.T) {
	names := []string{"a", "b", "c", "d", "e", "f"}
	entries := make([]gitclient.FileEntry, 0, len(names))
	for _, name := range names {
		entries = append(entries, gitclient.FileEntry{Path: name + ".md", Hash: name, Content: []byte(name)})
	}
	source := newGitTestSource()
	const held = 2
	source.FilePool = NewFilePool(held)
	store := newHeldStore(t)
	stalePath := testGitOutputDir + "/removed.md"
	store.files[stalePath] = []byte("removed from the repo")

	var stored []RawFileMetadata
	err := syncUntilCancelled(t, store, held, func(ctx context.Context) error {
		var err error
		stored, err = source.storeEntries(ctx, store, entries)
		return err
	})

	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, "syncing "+testGitOutputDir+" stopped")
	assert.Len(t, stored, held, "the files already started are still reported")
	assert.Len(t, store.files, 1+2*held, "only the files already started are written")
	assert.Contains(t, store.files, stalePath, "a cancelled sync must not delete")
}

// Crawls sharing a pool of one each still sync one file at a time, and none
// syncs more, so the total is the number of crawls.
func TestGitStoreEntriesSharingAPoolSyncOneFileEachAtLimitOne(t *testing.T) {
	repos := []string{"docs", "handbook", "runbooks"}
	pool := NewFilePool(1)
	store := newTrackingStore(int32(len(repos)))
	entries := make([]gitclient.FileEntry, 0, 6)
	for _, name := range []string{"a", "b", "c", "d", "e", "f"} {
		entries = append(entries, gitclient.FileEntry{Path: name + ".md", Hash: name, Content: []byte(name)})
	}
	var syncs sync.WaitGroup
	for _, repo := range repos {
		source := newGitTestSource()
		source.OutputDir, source.RepoSlug, source.FilePool = "pipelines/p/stages/crawl/"+repo, repo, pool
		syncs.Go(func() {
			stored, err := source.storeEntries(context.Background(), store, entries)
			assert.NoError(t, err)
			assert.Len(t, stored, len(entries))
		})
	}
	syncs.Wait()

	assert.Equal(t, int32(len(repos)), store.peak.Load(), "every crawl syncs a file")
	assert.Zero(t, store.violations.Load(), "a crawl synced more than one file past the shared limit")
	held, waiting := poolState(pool)
	assert.Zero(t, held)
	assert.Zero(t, waiting)
}
