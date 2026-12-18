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

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/auth"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/logger"
)

// SessionTokenMiddleware has every tool call act with the token on its own
// request, and refuses a call from anyone but the user who opened the session.
// A handler's context belongs to the session, so without it the token from
// initialize would be used even after the client refreshed it.
func SessionTokenMiddleware(identifier auth.TokenIdentifier) mcp.Middleware {
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method != "tools/call" {
				return next(ctx, method, req)
			}
			var header http.Header
			if extra := req.GetExtra(); extra != nil {
				header = extra.Header
			}
			token, err := auth.CheckRequestMatchesSession(ctx, header, identifier)
			if err != nil {
				return toolError(logger.FromContext(ctx), "request does not match the session it arrived on", err,
					"Error: this request could not be matched to your session. Reconnect and try again."), nil
			}
			return next(auth.WithAccessToken(ctx, token), method, req)
		}
	}
}
