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
	"net/http"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/auth"
)

// subjectIdentifier maps each known token to its subject; any other token is inactive.
type subjectIdentifier map[string]string

func (s subjectIdentifier) Identify(_ context.Context, token string) (*auth.IntrospectionResponse, error) {
	subject, ok := s[token]
	if !ok {
		return &auth.IntrospectionResponse{Active: false}, nil
	}
	return &auth.IntrospectionResponse{Active: true, Sub: subject}, nil
}

func TestSessionTokenMiddleware(t *testing.T) {
	// The session was opened with old-token; refreshed-token is the same user later on.
	sessionCtx := auth.WithAccessToken(
		auth.WithTokenInfo(context.Background(), &auth.IntrospectionResponse{Active: true, Sub: "user-123"}),
		"old-token",
	)
	identifier := subjectIdentifier{
		"old-token":       "user-123",
		"refreshed-token": "user-123",
		"mallory-token":   "user-999",
	}
	callWith := func(authorization string) *mcp.CallToolRequest {
		header := http.Header{}
		if authorization != "" {
			header.Set("Authorization", authorization)
		}
		return &mcp.CallToolRequest{Extra: &mcp.RequestExtra{Header: header}}
	}

	tests := []struct {
		name          string
		method        string
		req           mcp.Request
		wantCalled    bool
		wantToken     string
		wantToolError bool
	}{
		{
			// The bug this guards: the tool must act with the refreshed token, not the session's.
			name:       "a refreshed token reaches the tool",
			method:     "tools/call",
			req:        callWith("Bearer refreshed-token"),
			wantCalled: true,
			wantToken:  "refreshed-token",
		},
		{
			name:          "another user's token is refused before the tool runs",
			method:        "tools/call",
			req:           callWith("Bearer mallory-token"),
			wantToolError: true,
		},
		{
			name:          "a call without a bearer token is refused",
			method:        "tools/call",
			req:           callWith(""),
			wantToolError: true,
		},
		{
			name:          "a call with no transport headers is refused",
			method:        "tools/call",
			req:           &mcp.CallToolRequest{},
			wantToolError: true,
		},
		{
			// Only tool calls act with the caller's token, so nothing else is checked.
			name:       "other methods pass through untouched",
			method:     "tools/list",
			req:        &mcp.ListToolsRequest{},
			wantCalled: true,
			wantToken:  "old-token",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var called bool
			var gotToken string
			next := func(ctx context.Context, _ string, _ mcp.Request) (mcp.Result, error) {
				called = true
				gotToken, _ = auth.AccessTokenFromContext(ctx)
				return &mcp.CallToolResult{}, nil
			}

			result, err := SessionTokenMiddleware(identifier)(next)(sessionCtx, tt.method, tt.req)
			if err != nil {
				t.Fatalf("unexpected protocol error: %v", err)
			}

			if called != tt.wantCalled {
				t.Fatalf("next called = %v, want %v", called, tt.wantCalled)
			}
			if gotToken != tt.wantToken {
				t.Errorf("tool saw token %q, want %q", gotToken, tt.wantToken)
			}
			toolResult, ok := result.(*mcp.CallToolResult)
			if !ok {
				t.Fatalf("result is %T, want *mcp.CallToolResult", result)
			}
			if toolResult.IsError != tt.wantToolError {
				t.Errorf("IsError = %v, want %v", toolResult.IsError, tt.wantToolError)
			}
		})
	}
}
