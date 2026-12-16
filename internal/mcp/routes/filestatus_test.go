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
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/auth"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/filestatus"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/k8sclient"
)

// fakeResolver returns stages, or one Snowflake stage when stages is nil.
type fakeResolver struct {
	err    error
	stages []filestatus.StageMV
}

func (f fakeResolver) GetFileStatusQueryConfig(_ context.Context, _ string) (*filestatus.QueryConfig, error) {
	if f.err != nil {
		return nil, f.err
	}
	stages := f.stages
	if stages == nil {
		stages = []filestatus.StageMV{{Name: "crawl", ProviderType: filestatus.StatusQuerierTypeSnowflake}}
	}
	return &filestatus.QueryConfig{Stages: stages}, nil
}

// fakeQuerier returns records for every stage, or fails every stage with err.
type fakeQuerier struct {
	err     error
	records []filestatus.StageRecord
}

func (f *fakeQuerier) StageRecords(
	_ context.Context, _ filestatus.StageMV, _ filestatus.RecordFilter,
) ([]filestatus.StageRecord, error) {
	return f.records, f.err
}

func TestFileStatusHandler(t *testing.T) {
	internalErr := errors.New("dial tcp 10.0.0.7:443: connection refused")

	tests := []struct {
		name       string
		pipeline   string
		query      string
		noToken    bool
		resolver   fakeResolver
		querier    *fakeQuerier
		wantStatus int
		wantBody   string
	}{
		{name: "pipeline_name is required", wantStatus: http.StatusBadRequest,
			wantBody: `{"error":"pipeline_name is required"}`},
		{name: "a request with no token is refused", pipeline: "docs", noToken: true,
			wantStatus: http.StatusUnauthorized, wantBody: `{"error":"oauth token not found"}`},
		{name: "a missing pipeline is 404", pipeline: "docs",
			resolver:   fakeResolver{err: fmt.Errorf("%w: %q", k8sclient.ErrPipelineNotFound, "docs")},
			wantStatus: http.StatusNotFound, wantBody: `{"error":"pipeline \"docs\" not found"}`},
		{name: "an unreadable pipeline is 500", pipeline: "docs", resolver: fakeResolver{err: internalErr},
			wantStatus: http.StatusInternalServerError, wantBody: `{"error":"pipeline \"docs\" is misconfigured"}`},
		{name: "file_id and file_name together are refused", pipeline: "docs", query: "file_id=a&file_name=b",
			wantStatus: http.StatusBadRequest, wantBody: `{"error":"file_id and file_name are mutually exclusive"}`},
		{name: "a non-numeric page is refused", pipeline: "docs", query: "page=x",
			wantStatus: http.StatusBadRequest, wantBody: `{"error":"invalid page parameter"}`},
		{name: "a page size above the maximum is refused", pipeline: "docs", query: "page_size=1001",
			wantStatus: http.StatusBadRequest,
			wantBody:   `{"error":"page and page_size must not be negative, and page_size must be at most 1000"}`},
		{name: "an unknown status is refused", pipeline: "docs", query: "status=bogus",
			wantStatus: http.StatusBadRequest,
			wantBody:   `{"error":"invalid status \"bogus\": use succeeded, failed, inaccessible, deleted or skipped"}`},
		{name: "a failed query does not pass its cause on", pipeline: "docs", querier: &fakeQuerier{err: internalErr},
			wantStatus: http.StatusInternalServerError,
			wantBody:   `{"error":"unable to retrieve file processing status, please try again later"}`},
		{name: "the status is returned for the page asked for", pipeline: "docs", query: "page=2&page_size=1",
			querier:    &fakeQuerier{records: []filestatus.StageRecord{{FileID: "a"}, {FileID: "b"}}},
			wantStatus: http.StatusOK,
			wantBody: `{"pipeline_name":"docs","total_files":2,"failed_files":0,"matching_files":2,"source_type":"","files":[` +
				`{"file_id":"b","file_path":"","file_name":"","file_url":"",` +
				`"stages":[{"name":"crawl","type":"","status":"succeeded","error":""}]}]}`},
		{name: "a stage that cannot be queried is reported, not an error", pipeline: "docs",
			resolver: fakeResolver{stages: []filestatus.StageMV{
				{Name: "crawl", ProviderType: filestatus.StatusQuerierTypeSnowflake},
				{Name: "embed", ProviderType: "postgres"},
			}},
			querier:    &fakeQuerier{records: []filestatus.StageRecord{{FileID: "a"}}},
			wantStatus: http.StatusOK,
			wantBody: `{"pipeline_name":"docs","total_files":1,"failed_files":0,"matching_files":1,"source_type":"","files":[` +
				`{"file_id":"a","file_path":"","file_name":"","file_url":"","stages":[` +
				`{"name":"crawl","type":"","status":"succeeded","error":""},` +
				`{"name":"embed","type":"","status":"unknown","error":""}]}],` +
				`"stage_errors":[{"stage":"embed","error":"could not be queried"}]}`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			querier := test.querier
			if querier == nil {
				querier = &fakeQuerier{}
			}
			handler := NewFileStatusHandler(test.resolver,
				func(providerType filestatus.StatusQuerierType) (filestatus.StageQuerier, error) {
					if providerType != filestatus.StatusQuerierTypeSnowflake {
						return nil, errors.New("unsupported")
					}
					return querier, nil
				},
				slog.New(slog.NewTextHandler(io.Discard, nil)))

			request := httptest.NewRequest(http.MethodGet, "/api/v1/pipelines/x/files?"+test.query, nil)
			request.SetPathValue("pipeline_name", test.pipeline)
			if !test.noToken {
				request = request.WithContext(auth.WithAccessToken(request.Context(), "token"))
			}
			recorder := httptest.NewRecorder()

			handler.ServeHTTP(recorder, request)

			assert.Equal(t, test.wantStatus, recorder.Code)
			assert.JSONEq(t, test.wantBody, recorder.Body.String())
		})
	}
}
