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

package filestatus

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/unstructured"
)

// fakeStageQuerier answers per stage name, and records the filter it was
// given. Stages are queried concurrently, so the filters are guarded.
type fakeStageQuerier struct {
	records map[string][]StageRecord
	errs    map[string]error
	mu      sync.Mutex
	filters map[string]RecordFilter
}

func (f *fakeStageQuerier) StageRecords(_ context.Context, stage StageMV, filter RecordFilter) ([]StageRecord, error) {
	f.mu.Lock()
	f.filters[stage.Name] = filter
	f.mu.Unlock()
	return f.records[stage.Name], f.errs[stage.Name]
}

func newFake(
	records map[string][]StageRecord, errs map[string]error,
) (*fakeStageQuerier, func(StatusQuerierType) (StageQuerier, error)) {
	fake := &fakeStageQuerier{records: records, errs: errs, filters: map[string]RecordFilter{}}
	return fake, func(providerType StatusQuerierType) (StageQuerier, error) {
		if providerType != StatusQuerierTypeSnowflake {
			return nil, errors.New("unsupported")
		}
		return fake, nil
	}
}

var (
	crawlStage   = StageMV{Name: "crawl", Type: "SourceCrawler", ProviderType: StatusQuerierTypeSnowflake}
	convertStage = StageMV{Name: "convert", Type: "DocumentProcessor", ProviderType: StatusQuerierTypeSnowflake}
	chunkStage   = StageMV{Name: "chunk", Type: "ChunksGenerator", ProviderType: StatusQuerierTypeSnowflake}
)

func states(file FileStatus) []StageState {
	got := make([]StageState, len(file.Stages))
	for i, stage := range file.Stages {
		got[i] = stage.Status
	}
	return got
}

// Every stage is queried on its own and the records are merged by file: any
// stage can list a file, whatever its type or position.
func TestStatusMergesStagesByFile(t *testing.T) {
	_, newQuerier := newFake(map[string][]StageRecord{
		"crawl": {
			{FileID: "b", FilePath: "docs/b.pdf", FileName: "b.pdf", FileURL: "https://example.com/b", SourceType: "s3"},
			{FileID: "a", FilePath: "docs/a.pdf", FileName: "a.pdf", SourceType: "s3"},
		},
		"convert": {
			{FileID: "a", FilePath: "store/a.pdf", FileURL: "https://example.com/a"},
			{FileID: "b", Error: "conversion failed: max attempts (3) reached"},
		},
		// Only a later stage knows c, for example a file since removed from the source.
		"chunk": {{FileID: "a"}, {FileID: "c", FilePath: "store/c.pdf"}},
	}, nil)

	stages := []StageMV{crawlStage, convertStage, chunkStage}
	result, err := Status(context.Background(), stages, newQuerier, FileStatusParams{})

	require.NoError(t, err)
	assert.Empty(t, result.StageErrors)
	assert.Equal(t, 3, result.TotalFiles)
	assert.Equal(t, 1, result.FailedFiles)
	assert.Equal(t, "s3", result.SourceType)
	require.Len(t, result.Files, 3)

	a, b, c := result.Files[0], result.Files[1], result.Files[2]
	assert.Equal(t, []string{"a", "b", "c"}, []string{a.FileID, b.FileID, c.FileID})
	// Display fields come from the first stage, in pipeline order, that has them.
	assert.Equal(t, "docs/a.pdf", a.FilePath)
	assert.Equal(t, "https://example.com/a", a.FileURL)
	assert.Equal(t, []StageState{StageSucceeded, StageSucceeded, StageSucceeded}, states(a))
	assert.Equal(t, []StageState{StageSucceeded, StageFailed, StageNotReached}, states(b))
	assert.Equal(t, "conversion failed: max attempts (3) reached", b.Stages[1].Error)
	assert.Equal(t, []StageState{StageNotReached, StageNotReached, StageSucceeded}, states(c))
	assert.Equal(t, "store/c.pdf", c.FilePath)
	assert.Equal(t, "convert", b.Stages[1].Name)
	assert.Equal(t, "DocumentProcessor", b.Stages[1].Type)
}

func TestStatusReadsSourceStatesFromTheError(t *testing.T) {
	_, newQuerier := newFake(map[string][]StageRecord{"crawl": {
		{FileID: "a", Error: "inaccessible: no longer shared with the service account"},
		{FileID: "b", Error: "deleted: no longer found in the source"},
		{FileID: "c", Error: "skipped: file is larger than the 128 MB limit"},
		{FileID: "d", Error: "error: file could not be downloaded, will retry"},
	}}, nil)

	result, err := Status(context.Background(), []StageMV{crawlStage}, newQuerier, FileStatusParams{})

	require.NoError(t, err)
	got := make([]StageState, len(result.Files))
	for i, file := range result.Files {
		got[i] = file.Stages[0].Status
	}
	assert.Equal(t, []StageState{StageInaccessible, StageDeleted, StageSkipped, StageFailed}, got)
	// Inaccessible counts as failed; deleted and skipped do not.
	assert.Equal(t, 2, result.FailedFiles)
}

// The Drive crawler's statuses must stay spelled as the source states read from its errors.
func TestSourceStatesMatchTheDriveStatuses(t *testing.T) {
	assert.Equal(t, gdrive.StatusInaccessible, string(StageInaccessible))
	assert.Equal(t, gdrive.StatusSkipped, string(StageSkipped))
	assert.Equal(t, unstructured.DriveStatusDeleted, string(StageDeleted))
}

// One stage failing does not fail the request: the rest is reported, the
// failed stage is unknown for every file, and stage_errors says so.
func TestStatusReportsAStageThatCannotBeQueried(t *testing.T) {
	_, newQuerier := newFake(
		map[string][]StageRecord{"crawl": {{FileID: "a"}}, "chunk": {{FileID: "a"}}},
		map[string]error{"convert": errors.New("dial tcp 10.0.0.7:443: connection refused")},
	)

	stages := []StageMV{crawlStage, convertStage, chunkStage}
	result, err := Status(context.Background(), stages, newQuerier, FileStatusParams{})

	require.NoError(t, err)
	require.Len(t, result.StageErrors, 1)
	assert.Equal(t, "convert", result.StageErrors[0].Stage)
	assert.Equal(t, "could not be queried", result.StageErrors[0].Error)
	assert.ErrorContains(t, result.StageErrors[0].Cause, "connection refused")
	require.Len(t, result.Files, 1)
	assert.Equal(t, []StageState{StageSucceeded, StageUnknown, StageSucceeded}, states(result.Files[0]))
	assert.Equal(t, 0, result.FailedFiles)

	// An unknown stage means the file can't be called succeeded.
	succeeded, err := Status(context.Background(), stages, newQuerier, FileStatusParams{Status: "succeeded"})
	require.NoError(t, err)
	assert.Empty(t, succeeded.Files)
}

func TestStatusReportsAStageOfAnUnsupportedType(t *testing.T) {
	_, newQuerier := newFake(map[string][]StageRecord{"crawl": {{FileID: "a"}}}, nil)
	otherType := StageMV{Name: "embed", Type: "VectorEmbeddingsGenerator", ProviderType: "postgres"}

	result, err := Status(context.Background(), []StageMV{crawlStage, otherType}, newQuerier, FileStatusParams{})

	require.NoError(t, err)
	require.Len(t, result.StageErrors, 1)
	assert.Equal(t, "embed", result.StageErrors[0].Stage)
	assert.Equal(t, []StageState{StageSucceeded, StageUnknown}, states(result.Files[0]))
}

func TestStatusErrorsWhenNoStageCanBeQueried(t *testing.T) {
	_, newQuerier := newFake(nil, map[string]error{"crawl": errors.New("timeout"), "convert": errors.New("timeout")})

	result, err := Status(context.Background(), []StageMV{crawlStage, convertStage}, newQuerier, FileStatusParams{})

	require.ErrorContains(t, err, "no stage could be queried")
	assert.Nil(t, result)

	_, err = Status(context.Background(), nil, newQuerier, FileStatusParams{})
	require.EqualError(t, err, "no stage records file status")
}

// The search narrows what each stage returns; the status filter narrows only
// the page, so the counts still cover every matching file.
func TestStatusFiltersAndPages(t *testing.T) {
	fake, newQuerier := newFake(map[string][]StageRecord{
		"crawl":   {{FileID: "a"}, {FileID: "b"}, {FileID: "c"}, {FileID: "d", Error: "inaccessible: not shared"}},
		"convert": {{FileID: "a"}, {FileID: "b", Error: "conversion failed"}, {FileID: "c"}},
	}, nil)
	stages := []StageMV{crawlStage, convertStage}
	ids := func(files []FileStatus) []string {
		got := make([]string, len(files))
		for i, file := range files {
			got[i] = file.FileID
		}
		return got
	}

	tests := []struct {
		name         string
		params       FileStatusParams
		want         []string
		wantMatching int
	}{
		{"failed", FileStatusParams{Status: "failed"}, []string{"b", "d"}, 2},
		{"succeeded needs every stage", FileStatusParams{Status: "succeeded"}, []string{"a", "c"}, 2},
		{"a source state", FileStatusParams{Status: "inaccessible"}, []string{"d"}, 1},
		{"the second page", FileStatusParams{Page: 2, PageSize: 3}, []string{"d"}, 4},
		{"a page past the end", FileStatusParams{Page: 9, PageSize: 3}, []string{}, 4},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result, err := Status(context.Background(), stages, newQuerier, test.params)

			require.NoError(t, err)
			assert.Equal(t, test.want, ids(result.Files))
			assert.Equal(t, test.wantMatching, result.MatchingFiles)
			assert.Equal(t, 4, result.TotalFiles)
			assert.Equal(t, 2, result.FailedFiles)
		})
	}

	_, err := Status(context.Background(), stages, newQuerier, FileStatusParams{FileID: "a"})
	require.NoError(t, err)
	assert.Equal(t, RecordFilter{FileID: "a"}, fake.filters["crawl"])
	assert.Equal(t, RecordFilter{FileID: "a"}, fake.filters["convert"])
}

// A name search matches the merged name, so a stage whose older records carry
// no name still reports its status, and the counts cover only matching files.
func TestStatusMatchesTheMergedName(t *testing.T) {
	fake, newQuerier := newFake(map[string][]StageRecord{
		"crawl":   {{FileID: "a", FileName: "Q3 Report.pdf"}, {FileID: "b", FileName: "notes.txt"}},
		"convert": {{FileID: "a"}, {FileID: "b", Error: "conversion failed"}},
	}, nil)

	result, err := Status(context.Background(), []StageMV{crawlStage, convertStage}, newQuerier,
		FileStatusParams{FileName: "report"})

	require.NoError(t, err)
	assert.Equal(t, RecordFilter{}, fake.filters["convert"])
	require.Len(t, result.Files, 1)
	assert.Equal(t, "a", result.Files[0].FileID)
	assert.Equal(t, []StageState{StageSucceeded, StageSucceeded}, states(result.Files[0]))
	assert.Equal(t, 1, result.TotalFiles)
	assert.Equal(t, 0, result.FailedFiles)
}
