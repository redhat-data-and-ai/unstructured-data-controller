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

func TestBuildStageRecordsQuery(t *testing.T) {
	stage := filestatus.StageMV{Name: "convert", Database: "docs-db", Schema: "marts", Table: "convert_mv"}

	tests := []struct {
		name      string
		filter    filestatus.RecordFilter
		wantQuery string
		wantArgs  []any
	}{
		{name: "every file, one row each",
			wantQuery: "SELECT FILE_ID, FILE_PATH, FILE_NAME, FILE_URL, SOURCE_TYPE, ERROR FROM DOCS_DB.MARTS.CONVERT_MV " +
				oneRowPerFile},
		{name: "one file", filter: filestatus.RecordFilter{FileID: "a"},
			wantQuery: "SELECT FILE_ID, FILE_PATH, FILE_NAME, FILE_URL, SOURCE_TYPE, ERROR FROM DOCS_DB.MARTS.CONVERT_MV " +
				"WHERE FILE_ID = ? " + oneRowPerFile,
			wantArgs: []any{"a"}},
		{name: "a file name matches itself, in any case", filter: filestatus.RecordFilter{FileName: `q1_100%\x`},
			wantQuery: "SELECT FILE_ID, FILE_PATH, FILE_NAME, FILE_URL, SOURCE_TYPE, ERROR FROM DOCS_DB.MARTS.CONVERT_MV " +
				`WHERE FILE_NAME ILIKE ? ESCAPE '\\' ` + oneRowPerFile,
			wantArgs: []any{`%q1\_100\%\\x%`}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			query, args := buildStageRecordsQuery(stage, test.filter)

			assert.Equal(t, test.wantQuery, query)
			assert.Equal(t, test.wantArgs, args)
		})
	}
}

func TestStageRecords(t *testing.T) {
	valid := func(value string) sql.NullString { return sql.NullString{String: value, Valid: true} }

	records := stageRecords([]stageRow{
		{fileID: valid("a"), filePath: valid("docs/a.pdf"), fileName: valid("a.pdf"), fileURL: valid("https://example.com/a"),
			sourceType: valid("s3"), recordErr: valid("conversion failed")},
		{fileID: valid("b")},
		{filePath: valid("orphan.pdf")},
	})

	assert.Equal(t, []filestatus.StageRecord{
		{FileID: "a", FilePath: "docs/a.pdf", FileName: "a.pdf", FileURL: "https://example.com/a", SourceType: "s3",
			Error: "conversion failed"},
		{FileID: "b"},
	}, records)
}
