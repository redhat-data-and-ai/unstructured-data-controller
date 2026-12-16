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

package routes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"strconv"

	"github.com/google/uuid"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/auth"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/filestatus"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/k8sclient"
)

// queryConfigResolver resolves a pipeline to the stages that record its file status.
type queryConfigResolver interface {
	GetFileStatusQueryConfig(ctx context.Context, name string) (*filestatus.QueryConfig, error)
}

type FileStatusHandler struct {
	k8sClient  queryConfigResolver
	newQuerier func(filestatus.StatusQuerierType) (filestatus.StatusQuerier, error)
	logger     *slog.Logger
}

// NewFileStatusHandler returns the handler serving a pipeline's file processing
// status. logger must not be nil.
func NewFileStatusHandler(
	k8sClient queryConfigResolver,
	newQuerier func(filestatus.StatusQuerierType) (filestatus.StatusQuerier, error),
	logger *slog.Logger,
) *FileStatusHandler {
	return &FileStatusHandler{k8sClient: k8sClient, newQuerier: newQuerier, logger: logger}
}

func (h *FileStatusHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	pipelineName := r.PathValue("pipeline_name")
	q := r.URL.Query()
	log := h.requestLogger(r, pipelineName)
	log.Info("request received", "method", r.Method,
		"file_id", q.Get("file_id"), "file_name", q.Get("file_name"), "status", q.Get("status"),
		"page", q.Get("page"), "page_size", q.Get("page_size"))

	if pipelineName == "" {
		log.Warn("missing pipeline_name")
		writeJSONError(w, log, "pipeline_name is required", http.StatusBadRequest)
		return
	}

	if _, ok := auth.AccessTokenFromContext(r.Context()); !ok {
		log.Warn("oauth token not found in context")
		writeJSONError(w, log, "oauth token not found", http.StatusUnauthorized)
		return
	}

	queryConfig, err := h.k8sClient.GetFileStatusQueryConfig(r.Context(), pipelineName)
	if errors.Is(err, k8sclient.ErrPipelineNotFound) {
		log.Warn("pipeline not found", "error", err)
		writeJSONError(w, log, fmt.Sprintf("pipeline %q not found", pipelineName), http.StatusNotFound)
		return
	}
	if err != nil {
		log.Error("failed to get pipeline query config", "error", err)
		writeJSONError(w, log, fmt.Sprintf("pipeline %q is misconfigured", pipelineName), http.StatusInternalServerError)
		return
	}

	page, err := parseOptionalInt(q.Get("page"))
	if err != nil {
		log.Warn("invalid page parameter", "error", err)
		writeJSONError(w, log, "invalid page parameter", http.StatusBadRequest)
		return
	}
	pageSize, err := parseOptionalInt(q.Get("page_size"))
	if err != nil {
		log.Warn("invalid page_size parameter", "error", err)
		writeJSONError(w, log, "invalid page_size parameter", http.StatusBadRequest)
		return
	}
	// The page bound keeps the offset from overflowing.
	if page < 0 || pageSize < 0 || pageSize > filestatus.MaxPageSize || page > math.MaxInt32 {
		log.Warn("paging parameters out of range", "page", page, "page_size", pageSize)
		writeJSONError(w, log, fmt.Sprintf("page and page_size must not be negative, and page_size must be at most %d",
			filestatus.MaxPageSize), http.StatusBadRequest)
		return
	}
	if err := filestatus.CheckStatusFilter(q.Get("status")); err != nil {
		log.Warn("invalid status parameter", "error", err)
		writeJSONError(w, log, err.Error(), http.StatusBadRequest)
		return
	}

	providerType, err := queryConfig.ProviderType()
	if err != nil {
		log.Error("pipeline stages cannot be queried together", "error", err)
		writeJSONError(w, log, fmt.Sprintf("pipeline %q is misconfigured", pipelineName), http.StatusInternalServerError)
		return
	}
	querier, err := h.newQuerier(providerType)
	if err != nil {
		log.Error("unsupported status provider", "provider", providerType, "error", err)
		writeJSONError(w, log, fmt.Sprintf("pipeline %q has an unsupported status provider", pipelineName),
			http.StatusInternalServerError)
		return
	}

	log.Info("querying file processing status",
		"provider", providerType, "stages", len(queryConfig.Stages))

	result, err := querier.GetFileProcessingStatus(r.Context(), *queryConfig,
		filestatus.FileStatusParams{
			FileID:   q.Get("file_id"),
			FileName: q.Get("file_name"),
			Status:   q.Get("status"),
			Page:     page,
			PageSize: pageSize,
		},
	)
	if err != nil {
		log.Error("failed to query file status", "error", err)
		writeJSONError(w, log, "unable to retrieve file processing status, please try again later", http.StatusInternalServerError)
		return
	}

	result.PipelineName = pipelineName

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(result); err != nil {
		log.Error("failed to encode response", "error", err)
		return
	}
	log.Info("request completed", "total_files", result.TotalFiles,
		"failed_files", result.FailedFiles, "files_returned", len(result.Files))
}

// requestLogger labels h.logger with the request's identity so every line it
// writes can be traced back to one call.
func (h *FileStatusHandler) requestLogger(r *http.Request, pipelineName string) *slog.Logger {
	username := ""
	if tokenInfo, ok := auth.TokenInfoFromContext(r.Context()); ok {
		username = tokenInfo.Username
	}
	return h.logger.With(
		"request_id", uuid.NewString(),
		"route", r.Pattern,
		"username", username,
		"pipeline_name", pipelineName,
	)
}

func parseOptionalInt(s string) (int, error) {
	if s == "" {
		return 0, nil
	}
	return strconv.Atoi(s)
}

func writeJSONError(w http.ResponseWriter, log *slog.Logger, msg string, status int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(map[string]string{"error": msg}); err != nil {
		log.Error("failed to encode error response", "error", err)
	}
}
