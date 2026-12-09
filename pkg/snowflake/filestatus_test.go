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
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/filestatus"
)

func TestStageStatusesUsesTheSourceRecordsStatus(t *testing.T) {
	stages := []filestatus.StageMV{{Name: "crawl"}, {Name: "convert"}}
	value := func(s string) sql.NullString { return sql.NullString{String: s, Valid: true} }
	none := sql.NullString{}

	tests := []struct {
		name         string
		sourceStatus sql.NullString
		errors       []sql.NullString
		found        []sql.NullString
		want         []filestatus.StageState
	}{
		{"a crawled and converted file", value("successful"), []sql.NullString{none, none},
			[]sql.NullString{value("f"), value("f")}, []filestatus.StageState{"succeeded", "succeeded"}},
		{"a file not shared with the crawler", value("inaccessible"), []sql.NullString{value("inaccessible: x"), none},
			[]sql.NullString{value("f"), none}, []filestatus.StageState{"inaccessible", "not_reached"}},
		{"a file removed from the source", value("deleted"), []sql.NullString{value("deleted: x"), none},
			[]sql.NullString{value("f"), value("f")}, []filestatus.StageState{"deleted", "succeeded"}},
		{"a file the source skipped", value("skipped"), []sql.NullString{value("skipped: x"), none},
			[]sql.NullString{value("f"), none}, []filestatus.StageState{"skipped", "not_reached"}},
		{"a source error", value("error"), []sql.NullString{value("error: x"), none},
			[]sql.NullString{value("f"), none}, []filestatus.StageState{"failed", "not_reached"}},
		{"a source without statuses keeps the error rule", none, []sql.NullString{value("boom"), none},
			[]sql.NullString{value("f"), none}, []filestatus.StageState{"failed", "not_reached"}},
		{"a later stage's error is a failure", none, []sql.NullString{none, value("boom")},
			[]sql.NullString{value("f"), value("f")}, []filestatus.StageState{"succeeded", "failed"}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := stageStatuses(stages, test.sourceStatus, test.errors, test.found)
			for i, want := range test.want {
				assert.Equal(t, want, got[i].Status, "stage %s", stages[i].Name)
			}
		})
	}
}

func TestBuildFileStatusQuery(t *testing.T) {
	qc := filestatus.QueryConfig{
		Source: filestatus.StageMV{Name: "crawl", Database: "db", Schema: "marts", Table: "crawl_mv"},
		Stages: []filestatus.StageMV{{Name: "convert", Database: "db", Schema: "marts", Table: "convert_mv"}},
	}

	t.Run("every crawled item is reported with its kind", func(t *testing.T) {
		query, _ := buildFileStatusQuery(qc, filestatus.FileStatusParams{PageSize: 10}, 0)
		assert.Contains(t, query, "COALESCE(KIND, 'file') AS ITEM_KIND, ERROR FROM DB.MARTS.CRAWL_MV) s0")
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

	t.Run("an unknown status filters nothing", func(t *testing.T) {
		query, args := buildFileStatusQuery(qc, filestatus.FileStatusParams{PageSize: 10, Status: "bogus"}, 0)
		assert.NotContains(t, query, "SOURCE_STATUS = ?")
		assert.Empty(t, args)
	})
}

func TestBuildFileStatusQuerySucceededFilter(t *testing.T) {
	qc := filestatus.QueryConfig{
		Source: filestatus.StageMV{Name: "crawl", Database: "db", Schema: "marts", Table: "crawl_mv"},
		Stages: []filestatus.StageMV{{Name: "convert", Database: "db", Schema: "marts", Table: "convert_mv"}},
	}

	query, args := buildFileStatusQuery(qc, filestatus.FileStatusParams{PageSize: 10, Status: "succeeded"}, 0)

	assert.Contains(t, query,
		"WHERE FOUND_0 IS NOT NULL AND ERROR_0 IS NULL AND FOUND_1 IS NOT NULL AND ERROR_1 IS NULL")
	assert.Empty(t, args)
}
