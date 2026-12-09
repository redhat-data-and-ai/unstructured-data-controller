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
	"strconv"
	"strings"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/auth"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/filestatus"
)

type SnowflakeQuerier struct{}

func (*SnowflakeQuerier) GetFileProcessingStatus(
	ctx context.Context, qc filestatus.QueryConfig, params filestatus.FileStatusParams,
) (*filestatus.FileStatusResult, error) {
	oauthToken, ok := auth.AccessTokenFromContext(ctx)
	if !ok {
		return nil, errors.New("oauth token not found in context")
	}

	if params.PageSize <= 0 {
		params.PageSize = filestatus.DefaultPageSize
	}
	if params.Page <= 0 {
		params.Page = 1
	}
	offset := (params.Page - 1) * params.PageSize

	if qc.Source.Table == "" {
		return nil, errors.New("no source stage configured")
	}
	stages := statusStages(qc)

	query, args := buildFileStatusQuery(qc, params, offset)

	scanner := func(rows *sql.Rows) (*filestatus.FileStatusResult, error) {
		return scanFileStatusRows(rows, stages)
	}
	return queryWithFunc(ctx, oauthToken, query, scanner, args...)
}

// statusStages lists the stages a file's status reports on, source first,
// matching the s0..sN aliases of the status query.
func statusStages(qc filestatus.QueryConfig) []filestatus.StageMV {
	return append([]filestatus.StageMV{qc.Source}, qc.Stages...)
}

func buildFileStatusQuery(qc filestatus.QueryConfig, params filestatus.FileStatusParams, offset int) (string, []any) {
	stages := statusStages(qc)

	// statuses columns: common fields from s0, then each stage's error, then each
	// stage's FILE_ID as FOUND, which is NULL when that stage has no row for the file.
	numStages := len(stages)
	statusCols := make([]string, 0, fileStatusFixedCols+2*numStages)
	statusCols = append(statusCols,
		"s0.FILE_ID", "s0.FILE_PATH", "s0.FILE_NAME", "s0.FILE_URL", "s0.SOURCE_TYPE",
		"s0.STATUS AS SOURCE_STATUS", "s0.ITEM_KIND",
	)
	// A source record without a status keeps the old rule: any error is a failure.
	errorExprs := []string{"(ERROR_0 IS NOT NULL AND COALESCE(SOURCE_STATUS, 'error') NOT IN ('deleted', 'skipped'))"}
	for i := range stages {
		statusCols = append(statusCols, fmt.Sprintf("s%d.ERROR AS ERROR_%d", i, i))
		if i > 0 {
			errorExprs = append(errorExprs, fmt.Sprintf("ERROR_%d IS NOT NULL", i))
		}
	}
	// Succeeded is a final verdict: every stage has the file and none recorded an error.
	doneExprs := make([]string, 0, numStages)
	for i := range stages {
		statusCols = append(statusCols, fmt.Sprintf("s%d.FILE_ID AS FOUND_%d", i, i))
		doneExprs = append(doneExprs, fmt.Sprintf("FOUND_%d IS NOT NULL AND ERROR_%d IS NULL", i, i))
	}
	failedCond := strings.Join(errorExprs, " OR ")
	succeededCond := strings.Join(doneExprs, " AND ")

	// FROM: s0 with all common fields, subsequent stages LEFT JOIN on FILE_ID for error only.
	// DISTINCT handles multi-row MVs (chunks, embeds).
	from := fmt.Sprintf(
		"(SELECT DISTINCT FILE_ID, FILE_PATH, FILE_NAME, FILE_URL, SOURCE_TYPE, STATUS, %s, ERROR FROM %s) s0",
		itemKind, qualifiedTable(qc.Source))
	for i := 1; i < len(stages); i++ {
		from += fmt.Sprintf(
			"\nLEFT JOIN (SELECT DISTINCT FILE_ID, ERROR FROM %s) s%d ON s0.FILE_ID = s%d.FILE_ID",
			qualifiedTable(stages[i]), i, i)
	}

	// The search narrows the counts and the page alike; status narrows only the page.
	var conditions []string
	var args []any
	if params.FileID != "" {
		conditions = append(conditions, "s0.FILE_ID = ?")
		args = append(args, params.FileID)
	}
	if params.FileName != "" {
		conditions = append(conditions, "s0.FILE_NAME LIKE ?")
		args = append(args, "%"+params.FileName+"%")
	}
	searchFilter := ""
	if len(conditions) > 0 {
		searchFilter = "\nWHERE " + strings.Join(conditions, " AND ")
	}
	pageFilter := ""
	switch filestatus.StageState(params.Status) {
	case filestatus.StageFailed:
		pageFilter = "\nWHERE " + failedCond
	case filestatus.StageSucceeded:
		pageFilter = "\nWHERE " + succeededCond
	case filestatus.StageInaccessible, filestatus.StageDeleted, filestatus.StageSkipped:
		pageFilter = "\nWHERE SOURCE_STATUS = ?"
		args = append(args, params.Status)
	default:
	}

	// counts LEFT JOIN page, so the counts come back even when no file is on the page.
	query := fmt.Sprintf(`WITH statuses AS (
SELECT %s
FROM %s%s
),
counts AS (
SELECT COUNT(*) AS TOTAL_COUNT, COUNT(CASE WHEN %s THEN 1 END) AS FAILED_COUNT,
MAX(SOURCE_TYPE) AS PIPELINE_SOURCE_TYPE FROM statuses
),
page AS (
SELECT * FROM statuses%s
ORDER BY FILE_ID
LIMIT %d OFFSET %d
)
SELECT page.*, counts.TOTAL_COUNT, counts.FAILED_COUNT, counts.PIPELINE_SOURCE_TYPE
FROM counts LEFT JOIN page ON TRUE
ORDER BY page.FILE_ID`,
		strings.Join(statusCols, ", "), from, searchFilter, failedCond, pageFilter, params.PageSize, offset)
	return query, args
}

// qualifiedTable names a stage's table under that stage's own database and
// schema, normalized the way every MCP tool normalizes Snowflake names.
func qualifiedTable(stage filestatus.StageMV) string {
	return fmt.Sprintf("%s.%s.%s",
		strings.ToUpper(strings.ReplaceAll(stage.Database, "-", "_")),
		strings.ToUpper(stage.Schema),
		strings.ToUpper(stage.Table))
}

// The fixed columns before the per-stage columns: FILE_ID, FILE_PATH,
// FILE_NAME, FILE_URL, SOURCE_TYPE, SOURCE_STATUS, ITEM_KIND.
const (
	sourceStatusCol     = 5
	itemKindCol         = 6
	fileStatusFixedCols = 7
)

// itemKind reports whether each crawled item is a file, folder or shortcut. A
// source that records files only has no KIND, so it defaults to a file.
const itemKind = "COALESCE(KIND, 'file') AS ITEM_KIND"

// sourceStates are the source record statuses reported as themselves rather
// than as failed.
var sourceStates = map[string]filestatus.StageState{
	"inaccessible": filestatus.StageInaccessible,
	"deleted":      filestatus.StageDeleted,
	"skipped":      filestatus.StageSkipped,
}

// scanFileStatusRows scans dynamically-columned rows into FileStatusResult.
// Column order: FILE_ID, FILE_PATH, FILE_NAME, FILE_URL, SOURCE_TYPE, SOURCE_STATUS, ITEM_KIND,
// ERROR_0..ERROR_{N-1}, FOUND_0..FOUND_{N-1}, TOTAL_COUNT, FAILED_COUNT,
// PIPELINE_SOURCE_TYPE. Every row carries the counts and the source type.
func scanFileStatusRows(rows *sql.Rows, stages []filestatus.StageMV) (*filestatus.FileStatusResult, error) {
	numStages := len(stages)
	foundStart := fileStatusFixedCols + numStages
	countsStart := foundStart + numStages
	numCols := countsStart + 3

	result := &filestatus.FileStatusResult{
		Files: make([]filestatus.FileStatus, 0),
	}

	countsRead := false
	for rows.Next() {
		values := make([]sql.NullString, numCols)
		ptrs := make([]any, numCols)
		for i := range ptrs {
			ptrs[i] = &values[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}

		if !countsRead {
			total, err := strconv.Atoi(values[countsStart].String)
			if err != nil {
				return nil, fmt.Errorf("failed to parse total_count: %w", err)
			}
			failed, err := strconv.Atoi(values[countsStart+1].String)
			if err != nil {
				return nil, fmt.Errorf("failed to parse failed_count: %w", err)
			}
			result.TotalFiles, result.FailedFiles = total, failed
			result.SourceType = values[countsStart+2].String
			countsRead = true
		}
		// An empty page still returns one row, to carry the counts.
		if !values[0].Valid {
			continue
		}

		result.Files = append(result.Files, filestatus.FileStatus{
			FileID:   values[0].String,
			FilePath: values[1].String,
			FileName: values[2].String,
			FileURL:  values[3].String,
			Kind:     values[itemKindCol].String,
			Stages: stageStatuses(stages, values[sourceStatusCol],
				values[fileStatusFixedCols:foundStart], values[foundStart:countsStart]),
		})
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating rows: %w", err)
	}

	return result, nil
}

// stageStatuses reports each stage's outcome for one file. errorCols and
// foundCols must hold one entry per stage, in the same order; sourceStatus is
// the source record's own status, if it has one.
func stageStatuses(
	stages []filestatus.StageMV, sourceStatus sql.NullString, errorCols, foundCols []sql.NullString,
) []filestatus.StageStatus {
	statuses := make([]filestatus.StageStatus, len(stages))
	for i, stage := range stages {
		var state filestatus.StageState
		switch {
		case !foundCols[i].Valid:
			state = filestatus.StageNotReached
		case i == 0 && sourceStates[sourceStatus.String] != "":
			state = sourceStates[sourceStatus.String]
		case errorCols[i].Valid:
			state = filestatus.StageFailed
		default:
			state = filestatus.StageSucceeded
		}
		statuses[i] = filestatus.StageStatus{
			Name:   stage.Name,
			Type:   stage.Type,
			Status: state,
			Error:  errorCols[i].String,
		}
	}
	return statuses
}

func (*SnowflakeQuerier) ListPipelineFiles(
	ctx context.Context, stage filestatus.StageMV, limit int,
) ([]filestatus.FileListResult, error) {
	oauthToken, ok := auth.AccessTokenFromContext(ctx)
	if !ok {
		return nil, errors.New("oauth token not found in context")
	}

	if limit <= 0 {
		limit = filestatus.MCPDefaultLimit
	}
	query := fmt.Sprintf(
		`SELECT FILE_ID, FILE_PATH, FILE_NAME, FILE_URL, %s FROM %s ORDER BY FILE_ID LIMIT %d`,
		itemKind, qualifiedTable(stage), limit,
	)
	return queryRows[filestatus.FileListResult](ctx, oauthToken, query)
}
