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

package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/auth"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/filestatus"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/k8sclient"
)

// fakeStatusConfig returns stages, or one Snowflake stage when stages is nil.
type fakeStatusConfig struct {
	err    error
	stages []filestatus.StageMV
}

func (f fakeStatusConfig) GetFileStatusQueryConfig(_ context.Context, _ string) (*filestatus.QueryConfig, error) {
	if f.err != nil {
		return nil, f.err
	}
	stages := f.stages
	if stages == nil {
		stages = []filestatus.StageMV{{Name: "crawl", ProviderType: filestatus.StatusQuerierTypeSnowflake, Table: "CRAWL_MV"}}
	}
	return &filestatus.QueryConfig{Stages: stages}, nil
}

// fakeStatusQuerier returns records for every stage, or fails every stage with err.
type fakeStatusQuerier struct {
	records []filestatus.StageRecord
	err     error
}

func (f *fakeStatusQuerier) StageRecords(
	_ context.Context, _ filestatus.StageMV, _ filestatus.RecordFilter,
) ([]filestatus.StageRecord, error) {
	return f.records, f.err
}

func TestPipelineProcessingStatusHandler(t *testing.T) {
	withToken := auth.WithAccessToken(context.Background(), "token")
	internalErr := errors.New("dial tcp 10.0.0.7:443: connection refused")

	tests := []struct {
		name            string
		ctx             context.Context
		args            getPipelineProcessingStatusArgs
		config          fakeStatusConfig
		querier         *fakeStatusQuerier
		wantError       string
		wantFiles       int
		wantTotal       int
		wantStageErrors []string
	}{
		{name: "pipeline_name is required", ctx: withToken,
			wantError: "Error: pipeline_name is required. Call list_unstructured_data_pipelines_for_user first to get the pipeline name."},
		{name: "a pipeline outside the allow-list is refused",
			ctx:       context.WithValue(withToken, pipelineFilterCtxKey{}, "other"),
			args:      getPipelineProcessingStatusArgs{PipelineName: "docs"},
			wantError: `Error: pipeline "docs" is not accessible in this session.`},
		{name: "file_id and file_name are mutually exclusive", ctx: withToken,
			args:      getPipelineProcessingStatusArgs{PipelineName: "docs", FileID: "a", FileName: "b"},
			wantError: "Error: file_id and file_name are mutually exclusive. Provide only one."},
		{name: "an unknown status is refused", ctx: withToken,
			args:      getPipelineProcessingStatusArgs{PipelineName: "docs", Status: "bogus"},
			wantError: `Error: invalid status "bogus": use succeeded, failed, inaccessible, deleted or skipped`},
		{name: "a request with no token is refused", ctx: context.Background(),
			args: getPipelineProcessingStatusArgs{PipelineName: "docs"}, wantError: errOAuthTokenNotFound},
		{name: "a missing pipeline is named as missing", ctx: withToken,
			args:      getPipelineProcessingStatusArgs{PipelineName: "docs"},
			config:    fakeStatusConfig{err: fmt.Errorf("%w: %q", k8sclient.ErrPipelineNotFound, "docs")},
			wantError: `Error: there is no pipeline named "docs". Please verify the pipeline name is correct.`},
		{name: "an unreadable pipeline is not reported as missing", ctx: withToken,
			args: getPipelineProcessingStatusArgs{PipelineName: "docs"}, config: fakeStatusConfig{err: internalErr},
			wantError: `Error: pipeline "docs" has no readable file status configuration.`},
		{name: "a failed query does not pass its cause on", ctx: withToken,
			args: getPipelineProcessingStatusArgs{PipelineName: "docs"}, querier: &fakeStatusQuerier{err: internalErr},
			wantError: `Error: unable to retrieve file processing status for pipeline "docs". Please try again later.`},
		{name: "the default limit is used when none is given", ctx: withToken,
			args:      getPipelineProcessingStatusArgs{PipelineName: "docs"},
			querier:   &fakeStatusQuerier{records: manyRecords(filestatus.MCPDefaultLimit + 1)},
			wantFiles: filestatus.MCPDefaultLimit, wantTotal: filestatus.MCPDefaultLimit + 1},
		{name: "a limit above the maximum is clamped", ctx: withToken,
			args:      getPipelineProcessingStatusArgs{PipelineName: "docs", Limit: 5000},
			querier:   &fakeStatusQuerier{records: manyRecords(filestatus.MaxPageSize + 1)},
			wantFiles: filestatus.MaxPageSize, wantTotal: filestatus.MaxPageSize + 1},
		{name: "a stage that cannot be queried is reported, not an error", ctx: withToken,
			args: getPipelineProcessingStatusArgs{PipelineName: "docs"},
			config: fakeStatusConfig{stages: []filestatus.StageMV{
				{Name: "crawl", ProviderType: filestatus.StatusQuerierTypeSnowflake},
				{Name: "embed", ProviderType: "postgres"},
			}},
			querier:   &fakeStatusQuerier{records: []filestatus.StageRecord{{FileID: "a"}}},
			wantFiles: 1, wantTotal: 1, wantStageErrors: []string{"embed"}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			querier := test.querier
			if querier == nil {
				querier = &fakeStatusQuerier{}
			}
			handler := pipelineProcessingStatusHandler(test.config,
				func(providerType filestatus.StatusQuerierType) (filestatus.StageQuerier, error) {
					if providerType != filestatus.StatusQuerierTypeSnowflake {
						return nil, errors.New("unsupported")
					}
					return querier, nil
				})

			result, _, err := handler(test.ctx, nil, test.args)

			require.NoError(t, err)
			require.Len(t, result.Content, 1)
			text, ok := result.Content[0].(*mcp.TextContent)
			require.True(t, ok)
			if test.wantError != "" {
				assert.True(t, result.IsError)
				assert.Equal(t, test.wantError, text.Text)
				return
			}
			assert.False(t, result.IsError)
			var status filestatus.FileStatusResult
			require.NoError(t, json.Unmarshal([]byte(text.Text), &status))
			assert.Equal(t, "docs", status.PipelineName)
			assert.Len(t, status.Files, test.wantFiles)
			assert.Equal(t, test.wantTotal, status.TotalFiles)
			var stageErrors []string
			for _, stageErr := range status.StageErrors {
				stageErrors = append(stageErrors, stageErr.Stage)
			}
			assert.Equal(t, test.wantStageErrors, stageErrors)
		})
	}
}

// manyRecords returns count records with distinct, sortable file IDs.
func manyRecords(count int) []filestatus.StageRecord {
	records := make([]filestatus.StageRecord, count)
	for i := range records {
		records[i] = filestatus.StageRecord{FileID: fmt.Sprintf("f%05d", i)}
	}
	return records
}
