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

	if len(qc.Stages) == 0 {
		return nil, errors.New("no stage configured")
	}

	query, args := buildFileStatusQuery(qc, params, offset)

	scanner := func(rows *sql.Rows) (*filestatus.FileStatusResult, error) {
		return scanFileStatusRows(rows, qc.Stages)
	}
	// Qualified with the first stage's database and schema, because a row access
	// policy on its table may compare CURRENT_SCHEMA().
	return queryIn(ctx, oauthToken, snowflakeDatabase(qc.Stages[0]), strings.ToUpper(qc.Stages[0].Schema),
		query, scanner, args...)
}

// buildFileStatusQuery joins every stage to the first, aliasing them s0..sN in order.
func buildFileStatusQuery(qc filestatus.QueryConfig, params filestatus.FileStatusParams, offset int) (string, []any) {
	stages := qc.Stages

	// statuses columns: common fields from s0, then each stage's error, then each
	// stage's FILE_ID as FOUND, which is NULL when that stage has no row for the file.
	numStages := len(stages)
	statusCols := make([]string, 0, fileStatusFixedCols+2*numStages)
	statusCols = append(statusCols,
		"s0.FILE_ID", "s0.FILE_PATH", "s0.FILE_NAME", "s0.FILE_URL", "s0.SOURCE_TYPE",
		"s0.STATUS AS SOURCE_STATUS", "s0.ITEM_KIND",
	)
	// A source record without a status keeps the old rule: any error is a failure.
	errorExprs := []string{fmt.Sprintf("(ERROR_0 IS NOT NULL AND COALESCE(SOURCE_STATUS, 'error') NOT IN ('%s', '%s'))",
		filestatus.StageDeleted, filestatus.StageSkipped)}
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
	// Only a crawler's table has these columns; any other first stage lists its files without them.
	sourceCols := "FILE_PATH, FILE_NAME, FILE_URL, SOURCE_TYPE, STATUS, " + itemKind
	if !stages[0].IsSourceCrawler() {
		sourceCols = "NULL AS FILE_PATH, NULL AS FILE_NAME, NULL AS FILE_URL, NULL AS SOURCE_TYPE, NULL AS STATUS, '" +
			fileKind + "' AS ITEM_KIND"
	}
	from := fmt.Sprintf("(SELECT FILE_ID, %s, ERROR FROM %s %s) s0",
		sourceCols, qualifiedTable(stages[0]), oneRowPerFile)
	for i := 1; i < len(stages); i++ {
		from += fmt.Sprintf(
			"\nLEFT JOIN (SELECT FILE_ID, ERROR FROM %s %s) s%d ON s0.FILE_ID = s%d.FILE_ID",
			qualifiedTable(stages[i]), oneRowPerFile, i, i)
	}

	// The search narrows the counts and the page alike; status narrows only the page.
	var conditions []string
	var args []any
	if params.FileID != "" {
		conditions = append(conditions, "s0.FILE_ID = ?")
		args = append(args, params.FileID)
	}
	if params.FileName != "" {
		// Escaped so "_" and "%" in a name match themselves.
		escapedName := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(params.FileName)
		conditions = append(conditions, `s0.FILE_NAME ILIKE ? ESCAPE '\\'`)
		args = append(args, "%"+escapedName+"%")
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
SELECT COUNT(CASE WHEN %s THEN 1 END) AS TOTAL_COUNT, COUNT(CASE WHEN %s AND (%s) THEN 1 END) AS FAILED_COUNT,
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
		strings.Join(statusCols, ", "), from, searchFilter, isFile, isFile, failedCond, pageFilter, params.PageSize, offset)
	return query, args
}

// qualifiedTable names a stage's table under that stage's own database and
// schema, normalized the way every MCP tool normalizes Snowflake names.
func qualifiedTable(stage filestatus.StageMV) string {
	return fmt.Sprintf("%s.%s.%s", snowflakeDatabase(stage), strings.ToUpper(stage.Schema), strings.ToUpper(stage.Table))
}

func snowflakeDatabase(stage filestatus.StageMV) string {
	return strings.ToUpper(strings.ReplaceAll(stage.Database, "-", "_"))
}

// The fixed columns before the per-stage columns: FILE_ID, FILE_PATH,
// FILE_NAME, FILE_URL, SOURCE_TYPE, SOURCE_STATUS, ITEM_KIND.
const (
	sourceStatusCol     = 5
	itemKindCol         = 6
	fileStatusFixedCols = 7
)

// fileKind is the kind of item the later stages process; the crawler also
// records folders and shortcuts.
const fileKind = "file"

// itemKind reports whether each crawled item is a file, folder or shortcut. A
// source that records files only has no KIND, so it defaults to a file.
const itemKind = "COALESCE(KIND, '" + fileKind + "') AS ITEM_KIND"

// isFile selects the items the counts cover: files, not folders or shortcuts.
const isFile = "ITEM_KIND = '" + fileKind + "'"

// oneRowPerFile keeps one row per file, so a table holding several (chunks,
// or a stale record beside a newer one) neither repeats nor double counts it.
// The views carry no load time, so a row without an error wins.
const oneRowPerFile = "QUALIFY ROW_NUMBER() OVER (PARTITION BY FILE_ID ORDER BY ERROR NULLS FIRST) = 1"

// sourceStates are the source record statuses reported as themselves rather
// than as failed.
var sourceStates = map[string]filestatus.StageState{
	string(filestatus.StageInaccessible): filestatus.StageInaccessible,
	string(filestatus.StageDeleted):      filestatus.StageDeleted,
	string(filestatus.StageSkipped):      filestatus.StageSkipped,
}

// scanFileStatusRows scans dynamically-columned rows into FileStatusResult.
// Column order: FILE_ID, FILE_PATH, FILE_NAME, FILE_URL, SOURCE_TYPE, SOURCE_STATUS, ITEM_KIND,
// ERROR_0..ERROR_{N-1}, FOUND_0..FOUND_{N-1}, TOTAL_COUNT, FAILED_COUNT,
// PIPELINE_SOURCE_TYPE. Every row carries the counts and the source type.
func scanFileStatusRows(rows *sql.Rows, stages []filestatus.StageMV) (*filestatus.FileStatusResult, error) {
	numCols := fileStatusFixedCols + 2*len(stages) + 3
	var rowValues [][]sql.NullString
	for rows.Next() {
		values := make([]sql.NullString, numCols)
		ptrs := make([]any, numCols)
		for i := range ptrs {
			ptrs[i] = &values[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}
		rowValues = append(rowValues, values)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating rows: %w", err)
	}
	return fileStatusResult(rowValues, stages)
}

// fileStatusResult decodes the scanned rows of the status query, in the column
// order scanFileStatusRows describes.
func fileStatusResult(rowValues [][]sql.NullString, stages []filestatus.StageMV) (*filestatus.FileStatusResult, error) {
	foundStart := fileStatusFixedCols + len(stages)
	countsStart := foundStart + len(stages)
	result := &filestatus.FileStatusResult{Files: make([]filestatus.FileStatus, 0)}
	if len(rowValues) == 0 {
		return result, nil
	}

	counts := rowValues[0][countsStart:]
	total, err := strconv.Atoi(counts[0].String)
	if err != nil {
		return nil, fmt.Errorf("failed to parse total_count: %w", err)
	}
	failed, err := strconv.Atoi(counts[1].String)
	if err != nil {
		return nil, fmt.Errorf("failed to parse failed_count: %w", err)
	}
	result.TotalFiles, result.FailedFiles, result.SourceType = total, failed, counts[2].String

	for _, values := range rowValues {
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
			Stages: stageStatuses(stages, values[itemKindCol].String, values[sourceStatusCol],
				values[fileStatusFixedCols:foundStart], values[foundStart:countsStart]),
		})
	}
	return result, nil
}

// stageStatuses reports each stage's outcome for one item of the given kind.
// errorCols and foundCols must hold one entry per stage, in the same order;
// sourceStatus is the source record's own status, if it has one.
func stageStatuses(
	stages []filestatus.StageMV, kind string, sourceStatus sql.NullString, errorCols, foundCols []sql.NullString,
) []filestatus.StageStatus {
	statuses := make([]filestatus.StageStatus, len(stages))
	for i, stage := range stages {
		var state filestatus.StageState
		switch {
		case i > 0 && kind != fileKind:
			state = filestatus.StageNotApplicable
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
