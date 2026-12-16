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
	"fmt"
	"slices"
	"strings"
	"sync"
)

// stageQueryFailed is what a caller is told about a stage that could not be
// queried; the cause goes to the server log only.
const stageQueryFailed = "could not be queried"

// sourceStates are the record statuses reported as themselves rather than as
// failed, read from the start of a record's error ("inaccessible: ...").
var sourceStates = map[string]StageState{
	string(StageInaccessible): StageInaccessible,
	string(StageDeleted):      StageDeleted,
	string(StageSkipped):      StageSkipped,
}

// Status queries each stage with the querier its ProviderType selects, merges
// the records by file and returns one page of files. A stage that cannot be
// queried is listed in StageErrors and is unknown for every file; Status
// errors only when no stage can be queried.
func Status(
	ctx context.Context, stages []StageMV, newQuerier func(StatusQuerierType) (StageQuerier, error),
	params FileStatusParams,
) (*FileStatusResult, error) {
	if len(stages) == 0 {
		return nil, errors.New("no stage records file status")
	}
	filter := RecordFilter{FileID: params.FileID}
	records := make([][]StageRecord, len(stages))
	failures := make([]error, len(stages))
	var wg sync.WaitGroup
	for i, stage := range stages {
		wg.Go(func() {
			records[i], failures[i] = queryStage(ctx, stage, newQuerier, filter)
		})
	}
	wg.Wait()

	result := &FileStatusResult{}
	for i, err := range failures {
		if err != nil {
			result.StageErrors = append(result.StageErrors,
				StageError{Stage: stages[i].Name, Error: stageQueryFailed, Cause: err})
		}
	}
	if len(result.StageErrors) == len(stages) {
		return nil, fmt.Errorf("no stage could be queried: %w", errors.Join(failures...))
	}

	files, sourceType := mergeRecords(stages, records, failures)
	files = matchingName(files, params.FileName)
	result.TotalFiles, result.SourceType = len(files), sourceType
	matching := make([]FileStatus, 0, len(files))
	for _, file := range files {
		if isFailed(file) {
			result.FailedFiles++
		}
		if matchesStatus(file, StageState(params.Status)) {
			matching = append(matching, file)
		}
	}
	result.MatchingFiles = len(matching)
	result.Files = page(matching, params.Page, params.PageSize)
	return result, nil
}

func queryStage(
	ctx context.Context, stage StageMV, newQuerier func(StatusQuerierType) (StageQuerier, error), filter RecordFilter,
) ([]StageRecord, error) {
	querier, err := newQuerier(stage.ProviderType)
	if err != nil {
		return nil, fmt.Errorf("stage %q: %w", stage.Name, err)
	}
	records, err := querier.StageRecords(ctx, stage, filter)
	if err != nil {
		return nil, fmt.Errorf("querying stage %q: %w", stage.Name, err)
	}
	return records, nil
}

// mergeRecords joins the stages' records by file ID, sorted by it. A file's
// path, name and URL come from the first stage, in pipeline order, that has
// them; a stage with no record of the file is not reached, and a stage that
// could not be queried is unknown.
func mergeRecords(stages []StageMV, records [][]StageRecord, failures []error) ([]FileStatus, string) {
	byID := map[string]*FileStatus{}
	var sourceType string
	for i, stageRecords := range records {
		if failures[i] != nil {
			continue
		}
		for _, record := range stageRecords {
			file, ok := byID[record.FileID]
			if !ok {
				file = &FileStatus{FileID: record.FileID, Stages: make([]StageStatus, len(stages))}
				byID[record.FileID] = file
			}
			setIfEmpty(&file.FilePath, record.FilePath)
			setIfEmpty(&file.FileName, record.FileName)
			setIfEmpty(&file.FileURL, record.FileURL)
			setIfEmpty(&sourceType, record.SourceType)
			file.Stages[i] = StageStatus{Status: recordState(record.Error), Error: record.Error}
		}
	}

	files := make([]FileStatus, 0, len(byID))
	for _, file := range byID {
		for i, stage := range stages {
			status := &file.Stages[i]
			status.Name, status.Type = stage.Name, stage.Type
			if failures[i] != nil {
				status.Status = StageUnknown
			} else if status.Status == "" {
				status.Status = StageNotReached
			}
		}
		files = append(files, *file)
	}
	slices.SortFunc(files, func(a, b FileStatus) int { return strings.Compare(a.FileID, b.FileID) })
	return files, sourceType
}

// matchingName keeps the files whose name contains name, ignoring case. The
// name is the merged one, from the first stage that recorded it.
func matchingName(files []FileStatus, name string) []FileStatus {
	if name == "" {
		return files
	}
	name = strings.ToLower(name)
	return slices.DeleteFunc(files, func(file FileStatus) bool {
		return !strings.Contains(strings.ToLower(file.FileName), name)
	})
}

func setIfEmpty(field *string, value string) {
	if *field == "" {
		*field = value
	}
}

func recordState(recordErr string) StageState {
	if recordErr == "" {
		return StageSucceeded
	}
	if status, _, found := strings.Cut(recordErr, ":"); found {
		if state, ok := sourceStates[status]; ok {
			return state
		}
	}
	return StageFailed
}

func isFailed(file FileStatus) bool {
	return slices.ContainsFunc(file.Stages, func(stage StageStatus) bool {
		return stage.Status == StageFailed || stage.Status == StageInaccessible
	})
}

// matchesStatus applies the status filter. Succeeded is a final verdict, so a
// file with any stage not reached, failed or unknown does not match it.
func matchesStatus(file FileStatus, status StageState) bool {
	switch status {
	case "":
		return true
	case StageFailed:
		return isFailed(file)
	case StageSucceeded:
		return !slices.ContainsFunc(file.Stages, func(stage StageStatus) bool { return stage.Status != StageSucceeded })
	default:
		return slices.ContainsFunc(file.Stages, func(stage StageStatus) bool { return stage.Status == status })
	}
}

// page returns one page of files, pages counted from 1.
func page(files []FileStatus, pageNumber, pageSize int) []FileStatus {
	if pageSize <= 0 {
		pageSize = DefaultPageSize
	}
	if pageNumber <= 0 {
		pageNumber = 1
	}
	start := min((pageNumber-1)*pageSize, len(files))
	end := min(start+pageSize, len(files))
	return files[start:end]
}
