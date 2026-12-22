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
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	mcpauth "github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/auth"
)

// bearer sends whichever token the test currently holds, as a client does
// before and after it refreshes.
type bearer struct{ token *string }

func (b bearer) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Header.Set("Authorization", "Bearer "+*b.token)
	return http.DefaultTransport.RoundTrip(req)
}

// subjectProvider introspects each known token to its subject.
type subjectProvider map[string]string

func (subjectProvider) BuildAuthURL(string, string) (string, error) { return "", nil }
func (subjectProvider) ExchangeCode(context.Context, string, string) (*auth.ExternalToken, error) {
	return nil, nil
}
func (subjectProvider) RefreshToken(context.Context, string) (*auth.ExternalToken, error) {
	return nil, nil
}
func (p subjectProvider) IntrospectToken(_ context.Context, token string) (*auth.IntrospectionResponse, error) {
	subject, ok := p[token]
	return &auth.IntrospectionResponse{Active: ok, Sub: subject}, nil
}

// TestRequestTokenMiddleware runs a real streamable session behind the same
// chain as the server, so Authenticate, the go-sdk's session binding and the
// middleware are tested together.
func TestRequestTokenMiddleware(t *testing.T) {
	users := subjectProvider{"alice-1": "alice", "alice-2": "alice", "bob": "bob", "anon": ""}
	oauthMiddleware := auth.NewMiddleware(users, slog.New(slog.DiscardHandler), false)

	server := mcp.NewServer(&mcp.Implementation{Name: "test"}, nil)
	server.AddReceivingMiddleware(RequestTokenMiddleware)
	mcp.AddTool(server, &mcp.Tool{Name: "token"},
		func(ctx context.Context, _ *mcp.CallToolRequest, _ struct{}) (*mcp.CallToolResult, any, error) {
			token, _ := auth.AccessTokenFromContext(ctx)
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: token}}}, nil, nil
		})
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil)
	httpServer := httptest.NewServer(
		oauthMiddleware.Authenticate(mcpauth.RequireBearerToken(auth.VerifyBearerToken, nil)(handler)))
	t.Cleanup(httpServer.Close)

	connect := func(t *testing.T, token *string) *mcp.ClientSession {
		client := mcp.NewClient(&mcp.Implementation{Name: "client"}, nil)
		session, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{
			Endpoint: httpServer.URL, HTTPClient: &http.Client{Transport: bearer{token}},
		}, nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = session.Close() })
		return session
	}
	toolSees := func(t *testing.T, session *mcp.ClientSession) (string, error) {
		result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "token"})
		if err != nil {
			return "", err
		}
		return result.Content[0].(*mcp.TextContent).Text, nil
	}

	t.Run("a refreshed token reaches the tool instead of the one that opened the session", func(t *testing.T) {
		token := "alice-1"
		session := connect(t, &token)
		token = "alice-2"
		got, err := toolSees(t, session)
		require.NoError(t, err)
		assert.Equal(t, "alice-2", got)
	})

	t.Run("another user's token is refused on the session", func(t *testing.T) {
		token := "alice-1"
		session := connect(t, &token)
		token = "bob"
		_, err := toolSees(t, session)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "Forbidden", "the go-sdk refuses the session to another user with 403")
	})

	t.Run("a session whose token has no subject works with its own token", func(t *testing.T) {
		token := "anon"
		got, err := toolSees(t, connect(t, &token))
		require.NoError(t, err)
		assert.Equal(t, "anon", got)
	})
}
