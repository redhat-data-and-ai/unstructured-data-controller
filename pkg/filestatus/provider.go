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
	"fmt"
)

// CheckStatusFilter returns an error unless status is empty or a value the
// status filter accepts.
func CheckStatusFilter(status string) error {
	switch StageState(status) {
	case "", StageSucceeded, StageFailed, StageInaccessible, StageDeleted, StageSkipped:
		return nil
	default:
		return fmt.Errorf("invalid status %q: use succeeded, failed, inaccessible, deleted or skipped", status)
	}
}

const (
	// DefaultPageSize is the REST page size, kept small since REST callers page through results.
	DefaultPageSize = 100
	// MCPDefaultLimit is larger because the MCP tool does not page, so one call returns more.
	MCPDefaultLimit = 300
	// MaxPageSize bounds the memory a single request can use.
	MaxPageSize = 1000
)

type StatusQuerierType string

const (
	StatusQuerierTypeSnowflake StatusQuerierType = "snowflake"
)

// StageMV locates one stage's per-file records, as that stage's own query
// config declares them. Names are as declared; each querier applies its own
// identifier rules.
type StageMV struct {
	Name string
	Type string
	// ProviderType is the stage's query config type, which decides how it is queried.
	ProviderType StatusQuerierType
	Database     string
	Schema       string
	Table        string
}

type QueryConfig struct {
	// Stages are the stages that record file status, in pipeline order. Each is
	// queried on its own, by the querier its ProviderType selects.
	Stages []StageMV
}

// StageState is how far a file got in one stage.
type StageState string

const (
	StageSucceeded StageState = "succeeded"
	StageFailed    StageState = "failed"
	// StageNotReached means the stage has no record of the file, because the
	// file has not got that far or never will.
	StageNotReached StageState = "not_reached"
	// StageUnknown is a stage that could not be queried, so whether it has the
	// file is not known.
	StageUnknown StageState = "unknown"
	// StageInaccessible, StageDeleted and StageSkipped come from a record whose
	// error starts with that status, as the Drive crawler writes them. Only
	// inaccessible counts as failed.
	StageInaccessible StageState = "inaccessible"
	StageDeleted      StageState = "deleted"
	StageSkipped      StageState = "skipped"
)

type StageStatus struct {
	Name   string     `json:"name"`
	Type   string     `json:"type"`
	Status StageState `json:"status"`
	Error  string     `json:"error"`
}

type FileStatus struct {
	FileID   string        `json:"file_id"`
	FilePath string        `json:"file_path"`
	FileName string        `json:"file_name"`
	FileURL  string        `json:"file_url"`
	Stages   []StageStatus `json:"stages"`
}

// StageError names a stage that could not be queried.
type StageError struct {
	Stage string `json:"stage"`
	Error string `json:"error"`
	// Cause is the underlying error, for the server log only.
	Cause error `json:"-"`
}

type FileStatusResult struct {
	PipelineName string `json:"pipeline_name"`
	TotalFiles   int    `json:"total_files"`
	FailedFiles  int    `json:"failed_files"`
	// MatchingFiles counts the files the status filter selects, across every
	// page, so a caller can tell whether the list it got is all of them.
	MatchingFiles int          `json:"matching_files"`
	SourceType    string       `json:"source_type"`
	Files         []FileStatus `json:"files"`
	// StageErrors lists the stages that could not be queried. When it is set,
	// the status is incomplete: those stages are unknown for every file, and
	// files only they recorded are missing.
	StageErrors []StageError `json:"stage_errors,omitempty"`
}

type FileStatusParams struct {
	FileID   string
	FileName string
	Status   string
	Page     int
	PageSize int
}

// StageRecord is one file as a single stage recorded it.
type StageRecord struct {
	FileID     string
	FilePath   string
	FileName   string
	FileURL    string
	SourceType string
	// Error is empty when the stage processed the file without error.
	Error string
}

// RecordFilter narrows the records a stage returns. There is no name filter:
// records written before a stage recorded file names have none, so names are
// matched after the stages are merged.
type RecordFilter struct {
	FileID string
}

// StageQuerier reads one stage's records, one per file.
type StageQuerier interface {
	StageRecords(ctx context.Context, stage StageMV, filter RecordFilter) ([]StageRecord, error)
}
