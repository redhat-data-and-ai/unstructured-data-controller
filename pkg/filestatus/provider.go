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

	"github.com/redhat-data-and-ai/unstructured-data-controller/api/v1alpha1"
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

// IsSourceCrawler reports whether the stage is a SourceCrawler, the only stage
// whose table carries each item's path, name, URL, source type, status and kind.
func (stage StageMV) IsSourceCrawler() bool {
	return stage.Type == string(v1alpha1.StageTypeSourceCrawler)
}

type QueryConfig struct {
	// Stages are the stages that record file status, in pipeline order. The
	// files listed are the first stage's; the others are joined to it.
	Stages []StageMV
}

// ProviderType returns the provider every stage is queried with. Errors when
// there are no stages, or when stages use different providers, since one
// querier joins them all.
func (config QueryConfig) ProviderType() (StatusQuerierType, error) {
	if len(config.Stages) == 0 {
		return "", errors.New("no stage records file status")
	}
	first := config.Stages[0]
	for _, stage := range config.Stages[1:] {
		if stage.ProviderType != first.ProviderType {
			return "", fmt.Errorf("stages %q and %q use query config types %q and %q, which file status cannot combine",
				first.Name, stage.Name, first.ProviderType, stage.ProviderType)
		}
	}
	return first.ProviderType, nil
}

// StageState is how far a file got in one stage.
type StageState string

const (
	StageSucceeded StageState = "succeeded"
	StageFailed    StageState = "failed"
	// StageNotReached means the stage has no record of the file, because the
	// file has not got that far or never will.
	StageNotReached StageState = "not_reached"
	// StageNotApplicable is a later stage for a folder or shortcut, which
	// only the source stage records.
	StageNotApplicable StageState = "not_applicable"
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

type StatusQuerier interface {
	GetFileProcessingStatus(ctx context.Context, qc QueryConfig, params FileStatusParams) (*FileStatusResult, error)
}
