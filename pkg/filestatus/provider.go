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
	DefaultPageSize = 100
	MCPDefaultLimit = 300
	// MaxPageSize bounds the memory a single request can use.
	MaxPageSize = 1000
)

type StatusQuerierType string

const (
	StatusQuerierTypeSnowflake StatusQuerierType = "snowflake"
)

// StageMV locates one stage's per-file records. Names are as the pipeline
// declares them; each querier applies its own identifier rules.
type StageMV struct {
	Name     string
	Type     string
	Database string
	Schema   string
	Table    string
}

type QueryConfig struct {
	ProviderType StatusQuerierType
	// Source is the SourceCrawler stage, whose table lists every file in the
	// pipeline. The other stages are reported against it.
	Source StageMV
	// Stages are the other stages that record file status, in pipeline order.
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
	// StageInaccessible, StageDeleted and StageSkipped come from a source
	// record's own status. Only inaccessible counts as failed.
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
	FileID   string `json:"file_id"`
	FilePath string `json:"file_path"`
	FileName string `json:"file_name"`
	FileURL  string `json:"file_url"`
	// Kind is file, folder or shortcut.
	Kind   string        `json:"kind"`
	Stages []StageStatus `json:"stages"`
}

type FileStatusResult struct {
	PipelineName string       `json:"pipeline_name"`
	TotalFiles   int          `json:"total_files"`
	FailedFiles  int          `json:"failed_files"`
	SourceType   string       `json:"source_type"`
	Files        []FileStatus `json:"files"`
}

type FileStatusParams struct {
	FileID   string
	FileName string
	Status   string
	Page     int
	PageSize int
}

type FileListResult struct {
	FileID   string `json:"file_id" db:"file_id"`
	FilePath string `json:"file_path" db:"file_path"`
	FileName string `json:"file_name" db:"file_name"`
	FileURL  string `json:"file_url" db:"file_url"`
	Kind     string `json:"kind" db:"item_kind"`
}

type StatusQuerier interface {
	GetFileProcessingStatus(ctx context.Context, qc QueryConfig, params FileStatusParams) (*FileStatusResult, error)
	ListPipelineFiles(ctx context.Context, stage StageMV, limit int) ([]FileListResult, error)
}
