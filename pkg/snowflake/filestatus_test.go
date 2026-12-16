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

package snowflake

import (
	"database/sql"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/filestatus"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/unstructured"
)

func TestStageStatusesUsesTheSourceRecordsStatus(t *testing.T) {
	stages := []filestatus.StageMV{{Name: "crawl"}, {Name: "convert"}}
	value := func(s string) sql.NullString { return sql.NullString{String: s, Valid: true} }
	none := sql.NullString{}

	tests := []struct {
		name         string
		kind         string
		sourceStatus sql.NullString
		errors       []sql.NullString
		found        []sql.NullString
		want         []filestatus.StageState
	}{
		{"a crawled and converted file", "file", value("successful"), []sql.NullString{none, none},
			[]sql.NullString{value("f"), value("f")}, []filestatus.StageState{"succeeded", "succeeded"}},
		{"a file not shared with the crawler", "file", value("inaccessible"),
			[]sql.NullString{value("inaccessible: x"), none},
			[]sql.NullString{value("f"), none}, []filestatus.StageState{"inaccessible", "not_reached"}},
		{"a file removed from the source", "file", value("deleted"), []sql.NullString{value("deleted: x"), none},
			[]sql.NullString{value("f"), value("f")}, []filestatus.StageState{"deleted", "succeeded"}},
		{"a file the source skipped", "file", value("skipped"), []sql.NullString{value("skipped: x"), none},
			[]sql.NullString{value("f"), none}, []filestatus.StageState{"skipped", "not_reached"}},
		{"a source error", "file", value("error"), []sql.NullString{value("error: x"), none},
			[]sql.NullString{value("f"), none}, []filestatus.StageState{"failed", "not_reached"}},
		{"a source without statuses keeps the error rule", "file", none, []sql.NullString{value("boom"), none},
			[]sql.NullString{value("f"), none}, []filestatus.StageState{"failed", "not_reached"}},
		{"a folder only has a source stage", "folder", value("successful"), []sql.NullString{none, none},
			[]sql.NullString{value("f"), none}, []filestatus.StageState{"succeeded", "not_applicable"}},
		{"a later stage's error is a failure", "file", none, []sql.NullString{none, value("boom")},
			[]sql.NullString{value("f"), value("f")}, []filestatus.StageState{"succeeded", "failed"}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := stageStatuses(stages, test.kind, test.sourceStatus, test.errors, test.found)
			for i, want := range test.want {
				assert.Equal(t, want, got[i].Status, "stage %s", stages[i].Name)
			}
		})
	}
}

func TestBuildFileStatusQuery(t *testing.T) {
	qc := filestatus.QueryConfig{
		Stages: []filestatus.StageMV{
			{Name: "crawl", Type: "SourceCrawler", Database: "db", Schema: "marts", Table: "crawl_mv"},
			{Name: "convert", Database: "db", Schema: "marts", Table: "convert_mv"},
		},
	}

	t.Run("every crawled item is reported with its kind", func(t *testing.T) {
		query, _ := buildFileStatusQuery(qc, filestatus.FileStatusParams{PageSize: 10}, 0)
		assert.Contains(t, query, "COALESCE(KIND, 'file') AS ITEM_KIND, ERROR FROM DB.MARTS.CRAWL_MV "+oneRowPerFile+") s0")
	})

	t.Run("every stage contributes one row per file", func(t *testing.T) {
		query, _ := buildFileStatusQuery(qc, filestatus.FileStatusParams{PageSize: 10}, 0)
		assert.Contains(t, query, "(SELECT FILE_ID, ERROR FROM DB.MARTS.CONVERT_MV "+oneRowPerFile+") s1")
		assert.NotContains(t, query, "DISTINCT")
	})

	t.Run("deleted and skipped files are not failures", func(t *testing.T) {
		query, _ := buildFileStatusQuery(qc, filestatus.FileStatusParams{PageSize: 10, Status: "failed"}, 0)
		assert.Contains(t, query, "COALESCE(SOURCE_STATUS, 'error') NOT IN ('deleted', 'skipped')")
	})

	t.Run("a source status filter is bound, not interpolated", func(t *testing.T) {
		query, args := buildFileStatusQuery(qc, filestatus.FileStatusParams{PageSize: 10, Status: "inaccessible"}, 0)
		assert.Contains(t, query, "WHERE SOURCE_STATUS = ?")
		assert.Equal(t, []any{"inaccessible"}, args)
	})

	t.Run("a file name matches itself, in any case", func(t *testing.T) {
		query, args := buildFileStatusQuery(qc, filestatus.FileStatusParams{PageSize: 10, FileName: `report_v1%`}, 0)
		assert.Contains(t, query, `s0.FILE_NAME ILIKE ? ESCAPE '\\'`)
		assert.Equal(t, []any{`%report\_v1\%%`}, args)
	})

	t.Run("the counts cover files, not folders or shortcuts", func(t *testing.T) {
		query, _ := buildFileStatusQuery(qc, filestatus.FileStatusParams{PageSize: 10}, 0)
		assert.Contains(t, query, "COUNT(CASE WHEN ITEM_KIND = 'file' THEN 1 END) AS TOTAL_COUNT")
		assert.Contains(t, query, "COUNT(CASE WHEN ITEM_KIND = 'file' AND (")
	})

	t.Run("an unknown status filters nothing", func(t *testing.T) {
		query, args := buildFileStatusQuery(qc, filestatus.FileStatusParams{PageSize: 10, Status: "bogus"}, 0)
		assert.NotContains(t, query, "SOURCE_STATUS = ?")
		assert.Empty(t, args)
	})
}

// Without a crawler the first stage's table has none of the crawler's columns,
// so they come back empty and every listed item counts as a file.
func TestBuildFileStatusQueryWithoutACrawler(t *testing.T) {
	qc := filestatus.QueryConfig{
		Stages: []filestatus.StageMV{
			{Name: "convert", Type: "DocumentProcessor", Database: "db", Schema: "marts", Table: "convert_mv"},
			{Name: "chunks", Type: "ChunksGenerator", Database: "db", Schema: "marts", Table: "chunks_mv"},
		},
	}

	query, _ := buildFileStatusQuery(qc, filestatus.FileStatusParams{PageSize: 10}, 0)

	assert.Contains(t, query, "(SELECT FILE_ID, NULL AS FILE_PATH, NULL AS FILE_NAME, NULL AS FILE_URL, "+
		"NULL AS SOURCE_TYPE, NULL AS STATUS, 'file' AS ITEM_KIND, ERROR FROM DB.MARTS.CONVERT_MV "+oneRowPerFile+") s0")
	assert.NotContains(t, query, "COALESCE(KIND")
}

func TestBuildFileStatusQuerySucceededFilter(t *testing.T) {
	qc := filestatus.QueryConfig{
		Stages: []filestatus.StageMV{
			{Name: "crawl", Type: "SourceCrawler", Database: "db", Schema: "marts", Table: "crawl_mv"},
			{Name: "convert", Database: "db", Schema: "marts", Table: "convert_mv"},
		},
	}

	query, args := buildFileStatusQuery(qc, filestatus.FileStatusParams{PageSize: 10, Status: "succeeded"}, 0)

	assert.Contains(t, query,
		"WHERE FOUND_0 IS NOT NULL AND ERROR_0 IS NULL AND FOUND_1 IS NOT NULL AND ERROR_1 IS NULL")
	assert.Empty(t, args)
}

func TestFileStatusResult(t *testing.T) {
	stages := []filestatus.StageMV{{Name: "crawl", Type: "SourceCrawler"}, {Name: "convert", Type: "DocumentProcessor"}}
	value := func(s string) sql.NullString { return sql.NullString{String: s, Valid: true} }
	none := sql.NullString{}
	// FILE_ID, FILE_PATH, FILE_NAME, FILE_URL, SOURCE_TYPE, SOURCE_STATUS, ITEM_KIND,
	// ERROR_0, ERROR_1, FOUND_0, FOUND_1, TOTAL_COUNT, FAILED_COUNT, PIPELINE_SOURCE_TYPE.
	fileRow := []sql.NullString{value("a.pdf"), value("docs/a.pdf"), value("a.pdf"), value("https://x/a.pdf"),
		value("s3"), none, value("file"), none, value("conversion failed"), value("a.pdf"), value("a.pdf"),
		value("1"), value("1"), value("s3")}
	emptyPage := []sql.NullString{none, none, none, none, none, none, none, none, none, none, none,
		value("7"), value("2"), value("googleDrive")}

	t.Run("a page of files", func(t *testing.T) {
		result, err := fileStatusResult([][]sql.NullString{fileRow}, stages)
		require.NoError(t, err)
		assert.Equal(t, &filestatus.FileStatusResult{TotalFiles: 1, FailedFiles: 1, SourceType: "s3",
			Files: []filestatus.FileStatus{{FileID: "a.pdf", FilePath: "docs/a.pdf", FileName: "a.pdf",
				FileURL: "https://x/a.pdf", Kind: "file", Stages: []filestatus.StageStatus{
					{Name: "crawl", Type: "SourceCrawler", Status: "succeeded"},
					{Name: "convert", Type: "DocumentProcessor", Status: "failed", Error: "conversion failed"},
				}}}}, result)
	})

	t.Run("an empty page still carries the counts", func(t *testing.T) {
		result, err := fileStatusResult([][]sql.NullString{emptyPage}, stages)
		require.NoError(t, err)
		assert.Equal(t, &filestatus.FileStatusResult{TotalFiles: 7, FailedFiles: 2, SourceType: "googleDrive",
			Files: []filestatus.FileStatus{}}, result)
	})

	t.Run("an unreadable count is an error", func(t *testing.T) {
		badCounts := append(slices.Clone(emptyPage[:fileStatusFixedCols+4]), value("x"), value("0"), none)
		_, err := fileStatusResult([][]sql.NullString{badCounts}, stages)
		require.ErrorContains(t, err, "failed to parse total_count")
	})
}

// The source states are matched against the statuses the Drive crawler writes,
// so renaming one there must fail here rather than change what counts as failed.
func TestSourceStatesMatchTheDriveStatuses(t *testing.T) {
	assert.Equal(t, gdrive.StatusInaccessible, string(filestatus.StageInaccessible))
	assert.Equal(t, gdrive.StatusSkipped, string(filestatus.StageSkipped))
	assert.Equal(t, unstructured.DriveStatusDeleted, string(filestatus.StageDeleted))
	assert.Equal(t, gdrive.KindFile, fileKind)
}
