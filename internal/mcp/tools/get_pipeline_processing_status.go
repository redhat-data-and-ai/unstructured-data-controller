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
	"log/slog"

	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/auth"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/filestatus"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/k8sclient"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/logger"
)

type getPipelineProcessingStatusArgs struct {
	PipelineName string `json:"pipeline_name" jsonschema:"Name of the UnstructuredDataPipeline. If not known, call list_unstructured_data_pipelines_for_user first."`
	FileID       string `json:"file_id,omitempty" jsonschema:"Optional file ID to look up. Mutually exclusive with file_name."`
	FileName     string `json:"file_name,omitempty" jsonschema:"Optional case-insensitive substring of the file name. Mutually exclusive with file_id."`
	Status       string `json:"status,omitempty" jsonschema:"Optional filter: 'succeeded' for files every stage processed without error, 'failed' for files with a stage that failed or is inaccessible, or 'inaccessible', 'deleted' or 'skipped' for files the source reported that way. total_files and failed_files still count every matching file, ignoring this filter."`
	Limit        int    `json:"limit,omitempty" jsonschema:"Max number of files to return. Defaults to 300 if not specified."`
}

// fileStatusConfigResolver resolves a pipeline to the stages that record its file status.
type fileStatusConfigResolver interface {
	GetFileStatusQueryConfig(ctx context.Context, name string) (*filestatus.QueryConfig, error)
}

func RegisterGetPipelineProcessingStatus(s *mcp.Server, k8sClient fileStatusConfigResolver, newQuerier func(filestatus.StatusQuerierType) (filestatus.StageQuerier, error)) {
	mcp.AddTool(s, &mcp.Tool{
		Name:        "get_pipeline_processing_status",
		Description: `Get file processing status across all configured pipeline stages for a given pipeline. Each stage that records its files is queried on its own, and the results are merged by file: for every file any stage recorded, returns every stage's name, type, status and error, along with total and failed file counts. Status is succeeded, failed, or not_reached when the stage has no record of the file: it has not got that far yet, or an earlier stage failed. A crawl record can also report inaccessible (not shared with the crawler), deleted (removed from the source) or skipped; inaccessible files count as failed. At most limit files are listed; matching_files says how many match in all, so when it exceeds the files returned, narrow the search with file_id, file_name or status. If stage_errors is present, those stages could not be queried: they show as unknown for every file, the status is incomplete, and you must tell the user so.`,
	}, pipelineProcessingStatusHandler(k8sClient, newQuerier))
}

func pipelineProcessingStatusHandler(
	k8sClient fileStatusConfigResolver, newQuerier func(filestatus.StatusQuerierType) (filestatus.StageQuerier, error),
) mcp.ToolHandlerFor[getPipelineProcessingStatusArgs, any] {
	return func(ctx context.Context, _ *mcp.CallToolRequest, args getPipelineProcessingStatusArgs) (*mcp.CallToolResult, any, error) {
		username := ""
		if tokenInfo, ok := auth.TokenInfoFromContext(ctx); ok {
			username = tokenInfo.Username
		}
		ctx = logger.NewContext(ctx, uuid.NewString(), "get_pipeline_processing_status", username)
		log := logger.FromContext(ctx)

		log.Info("tool invoked", "pipeline_name", args.PipelineName)

		if args.PipelineName == "" {
			return toolError(log, "missing required parameter pipeline_name", nil,
				"Error: pipeline_name is required. Call list_unstructured_data_pipelines_for_user first to get the pipeline name."), nil, nil
		}
		if !isPipelineAllowed(ctx, args.PipelineName) {
			return toolError(log, "pipeline not in per-client allow-list", nil,
				fmt.Sprintf("Error: pipeline %q is not accessible in this session.", args.PipelineName)), nil, nil
		}
		if args.FileID != "" && args.FileName != "" {
			return toolError(log, "file_id and file_name both given", nil,
				"Error: file_id and file_name are mutually exclusive. Provide only one."), nil, nil
		}
		if err := filestatus.CheckStatusFilter(args.Status); err != nil {
			return toolError(log, "invalid status filter", err, "Error: "+err.Error()), nil, nil
		}
		if _, ok := auth.AccessTokenFromContext(ctx); !ok {
			return toolError(log, "oauth token not found in context", nil, errOAuthTokenNotFound), nil, nil
		}

		queryConfig, err := k8sClient.GetFileStatusQueryConfig(ctx, args.PipelineName)
		if err != nil {
			return pipelineConfigError(log, args.PipelineName, err), nil, nil
		}

		limit := args.Limit
		if limit <= 0 {
			limit = filestatus.MCPDefaultLimit
		}
		limit = min(limit, filestatus.MaxPageSize)

		log.Info("querying file processing status",
			"stages", len(queryConfig.Stages),
			"file_id", args.FileID, "file_name", args.FileName, "status", args.Status, "limit", limit)

		result, err := filestatus.Status(ctx, queryConfig.Stages, newQuerier,
			filestatus.FileStatusParams{
				FileID:   args.FileID,
				FileName: args.FileName,
				Status:   args.Status,
				PageSize: limit,
			},
		)
		if err != nil {
			return toolError(log, "failed to query file processing status", err,
				fmt.Sprintf("Error: unable to retrieve file processing status for pipeline %q. Please try again later.", args.PipelineName)), nil, nil
		}

		for _, stageErr := range result.StageErrors {
			log.Error("stage could not be queried, returning a partial status", "stage", stageErr.Stage, "error", stageErr.Cause)
		}
		result.PipelineName = args.PipelineName

		jsonBytes, err := json.Marshal(result)
		if err != nil {
			return toolError(log, "failed to marshal result", err, "Error: unable to encode the file processing status."), nil, nil
		}

		log.Info("completed successfully", "pipeline", args.PipelineName, "total_files", result.TotalFiles)
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(jsonBytes)}},
		}, nil, nil
	}
}

// pipelineConfigError tells a missing pipeline apart from one whose status
// config cannot be read, without passing the cause on to the caller.
func pipelineConfigError(log *slog.Logger, pipelineName string, err error) *mcp.CallToolResult {
	message := fmt.Sprintf("Error: pipeline %q has no readable file status configuration.", pipelineName)
	if errors.Is(err, k8sclient.ErrPipelineNotFound) {
		message = fmt.Sprintf("Error: there is no pipeline named %q. Please verify the pipeline name is correct.", pipelineName)
	}
	return toolError(log, "failed to get pipeline query config", err, message)
}
