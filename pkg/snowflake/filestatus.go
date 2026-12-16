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
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/auth"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/filestatus"
)

type SnowflakeQuerier struct{}

// StageRecords reads one stage's records, one row per file. The session is set
// to the stage table's own database and schema, because a row access policy on
// the table may compare CURRENT_SCHEMA().
func (*SnowflakeQuerier) StageRecords(
	ctx context.Context, stage filestatus.StageMV, filter filestatus.RecordFilter,
) ([]filestatus.StageRecord, error) {
	oauthToken, ok := auth.AccessTokenFromContext(ctx)
	if !ok {
		return nil, errors.New("oauth token not found in context")
	}
	if stage.Table == "" {
		return nil, fmt.Errorf("stage %q has no Snowflake table configured", stage.Name)
	}
	query, args := buildStageRecordsQuery(stage, filter)
	return queryIn(ctx, oauthToken, snowflakeDatabase(stage), strings.ToUpper(stage.Schema),
		query, scanStageRecords, args...)
}

// buildStageRecordsQuery selects the columns every stage's table has, one row
// per file.
func buildStageRecordsQuery(stage filestatus.StageMV, filter filestatus.RecordFilter) (string, []any) {
	var conditions []string
	var args []any
	if filter.FileID != "" {
		conditions = append(conditions, "FILE_ID = ?")
		args = append(args, filter.FileID)
	}
	if filter.FileName != "" {
		// Escaped so "_" and "%" in a name match themselves.
		escapedName := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(filter.FileName)
		conditions = append(conditions, `FILE_NAME ILIKE ? ESCAPE '\\'`)
		args = append(args, "%"+escapedName+"%")
	}
	where := ""
	if len(conditions) > 0 {
		where = " WHERE " + strings.Join(conditions, " AND ")
	}
	return fmt.Sprintf("SELECT FILE_ID, FILE_PATH, FILE_NAME, FILE_URL, SOURCE_TYPE, ERROR FROM %s%s %s",
		qualifiedTable(stage), where, oneRowPerFile), args
}

// stageRow is one row buildStageRecordsQuery selects; any column can be NULL.
type stageRow struct {
	fileID, filePath, fileName, fileURL, sourceType, recordErr sql.NullString
}

// scanStageRecords reads the rows buildStageRecordsQuery selects.
func scanStageRecords(rows *sql.Rows) ([]filestatus.StageRecord, error) {
	var scanned []stageRow
	for rows.Next() {
		var row stageRow
		if err := rows.Scan(&row.fileID, &row.filePath, &row.fileName, &row.fileURL, &row.sourceType,
			&row.recordErr); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}
		scanned = append(scanned, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating rows: %w", err)
	}
	return stageRecords(scanned), nil
}

// stageRecords turns scanned rows into records, NULL columns as empty. A row
// with no FILE_ID names no file and is skipped.
func stageRecords(rows []stageRow) []filestatus.StageRecord {
	records := make([]filestatus.StageRecord, 0, len(rows))
	for _, row := range rows {
		if !row.fileID.Valid {
			continue
		}
		records = append(records, filestatus.StageRecord{
			FileID:     row.fileID.String,
			FilePath:   row.filePath.String,
			FileName:   row.fileName.String,
			FileURL:    row.fileURL.String,
			SourceType: row.sourceType.String,
			Error:      row.recordErr.String,
		})
	}
	return records
}

// qualifiedTable names a stage's table under that stage's own database and
// schema, normalized the way every MCP tool normalizes Snowflake names.
func qualifiedTable(stage filestatus.StageMV) string {
	return fmt.Sprintf("%s.%s.%s", snowflakeDatabase(stage), strings.ToUpper(stage.Schema), strings.ToUpper(stage.Table))
}

func snowflakeDatabase(stage filestatus.StageMV) string {
	return strings.ToUpper(strings.ReplaceAll(stage.Database, "-", "_"))
}

// oneRowPerFile keeps one row per file, so a table holding several (chunks,
// or a stale record beside a newer one) neither repeats nor double counts it.
// The views carry no load time, so a row without an error wins.
const oneRowPerFile = "QUALIFY ROW_NUMBER() OVER (PARTITION BY FILE_ID ORDER BY ERROR NULLS FIRST) = 1"
