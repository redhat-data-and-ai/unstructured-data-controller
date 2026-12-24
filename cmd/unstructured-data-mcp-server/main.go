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

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/go-logr/logr"
	mcpauth "github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	mcproutes "github.com/redhat-data-and-ai/unstructured-data-controller/internal/mcp/routes"
	mcptools "github.com/redhat-data-and-ai/unstructured-data-controller/internal/mcp/tools"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/auth"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/embedding"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/filestatus"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/httpclient"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/k8sclient"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/logger"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/reranker"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/snowflake"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/telemetry"
	ctrl "sigs.k8s.io/controller-runtime"
)

const (
	serverName  = "unstructured-data-controller"
	defaultAddr = ":8080"

	// Tool calls are user-driven and low volume, unlike the controller's
	// continuous reconcile loops, so every trace is kept by default.
	// OTEL_TRACES_SAMPLER and OTEL_TRACES_SAMPLER_ARG override this.
	defaultTraceSampleRatio = 1.0

	// Telemetry gets its own flush budget rather than sharing the server's
	// shutdown context, which srv.Shutdown may already have consumed. The pod
	// sets no terminationGracePeriodSeconds, so Kubernetes allows 30s and the
	// worst case here (10s drain + 5s flush) fits comfortably.
	telemetryFlushTimeout = 5 * time.Second
)

// serverVersion is stamped at build time with -ldflags "-X main.serverVersion=...".
// It is reported both over the MCP protocol and as the service.version
// resource attribute.
var serverVersion = "dev"

func main() {
	logger.Init()
	ctrl.SetLogger(logr.FromSlogHandler(slog.Default().Handler()))

	// Configured from the standard OTEL_* environment variables, which the
	// deployment supplies through its existing envFrom ConfigMap. No endpoint
	// means no telemetry and no behaviour change.
	telemetryProvider, err := telemetry.Setup(context.Background(), telemetry.Config{
		ServiceName:      "unstructured-data-mcp-server",
		ServiceVersion:   serverVersion,
		TraceSampleRatio: defaultTraceSampleRatio,
		Logger:           ctrl.Log.WithName("telemetry"),
	})
	if err != nil {
		// Telemetry is optional. Setup returns a usable no-op Provider on
		// error, so a bad OTEL_* value must not take the server down.
		slog.Error("failed to set up telemetry, continuing without it", "error", err)
	}

	oauthCfg, err := auth.NewOAuthConfigFromEnv()
	if err != nil {
		slog.Error("failed to load OAuth configuration", "error", err)
		os.Exit(1)
	}

	provider, err := auth.NewGenericProvider(oauthCfg)
	if err != nil {
		slog.Error("failed to create OAuth provider", "error", err)
		os.Exit(1)
	}

	k8sClient, err := k8sclient.NewClient()
	if err != nil {
		slog.Error("failed to create kubernetes client", "error", err)
		os.Exit(1)
	}
	slog.Info("kubernetes client initialized successfully")

	mcpServer := mcp.NewServer(
		&mcp.Implementation{
			Name:    serverName,
			Version: serverVersion,
		},
		nil,
	)

	embeddingClient := embedding.NewHTTPClient(&embedding.HTTPClientConfig{
		Endpoint:   os.Getenv("EMBEDDING_ENDPOINT"),
		APIKey:     os.Getenv("EMBEDDING_API_KEY"),
		AuthFormat: "Bearer",
		ModelName:  os.Getenv("EMBEDDING_MODEL_NAME"),
		// An interactive tool call should fail fast, not wait out a retry budget.
		RetryPolicy: &httpclient.Policy{},
	})

	// Reranking is enabled by an explicit flag, never by the presence of its
	// other settings. Inferring enablement from configuration makes "switched
	// off" and "misconfigured" look identical from the outside, so a typo in a
	// variable name silently turns the feature off.
	rerankerClient, rerankerPoolDepth, err := buildRerankerClient()
	if err != nil {
		slog.Error("invalid reranker configuration", "error", err)
		os.Exit(1)
	}

	oauthStore := auth.NewOAuthStore()

	var middlewareOpts []auth.MiddlewareOption
	if oauthCfg.TokenValidation == auth.ValidationJWKS {
		middlewareOpts = append(middlewareOpts, auth.WithJWKSVerifier(
			auth.NewJWKSVerifier(oauthCfg.JWKSURL, oauthCfg.Issuer, nil)))
		slog.Warn("validating tokens by signature, not introspection",
			"issuer", oauthCfg.Issuer,
			"note", "a token revoked before it expires stays accepted; use introspection in production")
	}

	oauthMiddleware := auth.NewMiddleware(provider, slog.Default(), oauthCfg.DisableIntrospection,
		middlewareOpts...)
	oauthServer := auth.NewOAuthServer(provider, oauthCfg.CallbackURL, oauthStore, slog.Default())
	mcpServer.AddReceivingMiddleware(mcptools.RequestTokenMiddleware)

	mcptools.RegisterListPipelines(mcpServer, k8sClient)
	mcptools.RegisterGetChunksForEmbeddings(mcpServer, k8sClient, embeddingClient, rerankerClient, rerankerPoolDepth)
	if err := mcptools.RegisterSearchChunks(mcpServer, k8sClient, embeddingClient); err != nil {
		slog.Error("failed to register search_chunks", "error", err)
		os.Exit(1)
	}
	mcptools.RegisterGetProcessedDocument(mcpServer, k8sClient)
	mcptools.RegisterGetCitationImage(mcpServer, k8sClient)
	mcptools.RegisterGetPipelineProcessingStatus(mcpServer, k8sClient, newStatusQuerier)

	if reason := driveSearchDisabledReason(oauthCfg); reason == "" {
		mcptools.RegisterSearchGoogleDrive(mcpServer, k8sClient)
		slog.Info("Google Drive search enabled")
	} else {
		slog.Info("Google Drive search disabled", "reason", reason)
	}

	mcpHandler := mcp.NewStreamableHTTPHandler(
		func(_ *http.Request) *mcp.Server { return mcpServer },
		nil,
	)

	mux := http.NewServeMux()
	// RequireBearerToken hands the go-sdk each request's token and user, so it
	// binds a session to the user who opened it.
	protectedMCP := oauthMiddleware.Authenticate(
		mcpauth.RequireBearerToken(auth.VerifyBearerToken, nil)(mcpHandler))
	filteredMCP := mcptools.PipelineFilterMiddleware(protectedMCP)
	mux.Handle("/mcp", filteredMCP)
	mux.Handle("/mcp/{$}", filteredMCP) // match with trailing slash too

	// OAuth discovery (unauthenticated)
	mux.Handle("/.well-known/oauth-protected-resource", oauthMiddleware.ProtectedResourceMetadataHandler())
	mux.Handle("/.well-known/oauth-authorization-server", oauthMiddleware.MetadataHandler())

	// OAuth authorization server endpoints (unauthenticated)
	mux.HandleFunc("/auth/register", oauthServer.HandleRegister)
	mux.HandleFunc("/auth/authorize", oauthServer.HandleAuthorize)
	mux.HandleFunc("/auth/callback/oidc", oauthServer.HandleCallback)
	mux.HandleFunc("/auth/complete/{token}", oauthServer.HandleComplete)
	mux.HandleFunc("/auth/token", oauthServer.HandleToken)

	// REST API endpoints (OAuth-protected)
	fileStatusHandler := mcproutes.NewFileStatusHandler(k8sClient, newStatusQuerier, slog.Default())
	mux.Handle("GET /api/v1/pipelines/{pipeline_name}/files", oauthMiddleware.Authenticate(fileStatusHandler))

	mux.HandleFunc("/healthz", healthHandler)
	mux.HandleFunc("/readyz", healthHandler)

	addr := defaultAddr
	if port := os.Getenv("MCP_SERVER_PORT"); port != "" {
		addr = ":" + port
	}

	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
		// WriteTimeout intentionally unset: Streamable HTTP uses SSE which requires long-lived responses.
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	serveErr := make(chan error, 1)
	go func() {
		slog.Info("MCP server starting", "addr", addr, "endpoint", "/mcp")
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErr <- err
		}
	}()

	// Wait for a signal or for the listener to fail. Reporting the failure
	// over a channel rather than calling os.Exit inside the goroutine keeps
	// every exit path running the shutdown sequence below, so the telemetry
	// flush cannot be skipped.
	var listenErr error
	select {
	case <-ctx.Done():
	case listenErr = <-serveErr:
		slog.Error("server failed to start", "error", listenErr)
	}

	slog.Info("shutting down MCP server")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Close active MCP sessions concurrently — terminates SSE streams so
	// Shutdown doesn't block. Shutdown is called first to stop accepting
	// new connections, preventing new sessions from sneaking in.
	go func() {
		for session := range mcpServer.Sessions() {
			_ = session.Close()
		}
	}()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		slog.Error("server shutdown error", "error", err)
	}
	oauthMiddleware.Close()
	oauthStore.Close()

	// Fresh context: shutdownCtx above shares its 10s budget with
	// srv.Shutdown and may already be expired, and the SDK's flush returns
	// immediately on an expired context, dropping whatever is buffered.
	flushCtx, cancelFlush := context.WithTimeout(context.Background(), telemetryFlushTimeout)
	if err := telemetryProvider.Shutdown(flushCtx); err != nil {
		slog.Error("failed to flush telemetry", "error", err)
	}
	cancelFlush()

	slog.Info("MCP server stopped")

	if listenErr != nil {
		os.Exit(1)
	}
}

// driveSearchDisabledReason returns why the Drive search tool stays switched
// off, or "" when it can be registered.
//
// Drive search runs as a service account that can read the whole corpus, and
// narrows the results by querying Snowflake as the caller. So the caller's
// identity decides what comes back, and the tool refuses to exist unless that
// identity can be trusted. A failure to start the feature, never to degrade it.
func driveSearchDisabledReason(oauthCfg *auth.OAuthConfig) string {
	if oauthCfg.DisableIntrospection {
		return "SSO_DISABLE_INTROSPECTION is set, so the caller's identity is an unverified claim"
	}
	return ""
}

// buildRerankerClient constructs the reranker from the environment. It returns
// a nil client when reranking is switched off, and an error when it is
// switched on but configured wrongly: the runtime fallback to cosine ordering
// is for a reranker that breaks later, not one never configured correctly.
func buildRerankerClient() (reranker.Reranker, int, error) {
	if !rerankerEnabled() {
		slog.Info("reranking disabled, ENABLE_RERANKER is not true")
		return nil, mcptools.DefaultRerankerPool, nil
	}

	endpoint := os.Getenv("RERANKER_ENDPOINT")
	if endpoint == "" {
		return nil, 0, errors.New("ENABLE_RERANKER is true but RERANKER_ENDPOINT is empty")
	}
	modelName := os.Getenv("RERANKER_MODEL_NAME")
	if modelName == "" {
		return nil, 0, errors.New("ENABLE_RERANKER is true but RERANKER_MODEL_NAME is empty")
	}

	poolDepth, err := resolveRerankerPoolDepth(os.Getenv("RERANKER_CANDIDATE_POOL"))
	if err != nil {
		return nil, 0, err
	}

	apiKey := os.Getenv("RERANKER_API_KEY")
	// A bearer token on a plain-HTTP endpoint travels in cleartext. In-cluster
	// HTTP is a legitimate deployment, so this warns rather than refusing, but
	// it must be visible: the alternative is leaking a credential on every query
	// with nothing in the logs to say so.
	if apiKey != "" && !strings.HasPrefix(strings.ToLower(endpoint), "https://") {
		slog.Warn("RERANKER_API_KEY will be sent over a non-HTTPS connection in cleartext",
			"endpoint", endpoint)
	}

	slog.Info("reranker client initialized",
		"endpoint", endpoint, "model", modelName, "candidate_pool", poolDepth)

	return reranker.NewHTTPClient(&reranker.HTTPClientConfig{
		Endpoint:   endpoint,
		APIKey:     apiKey,
		AuthFormat: "Bearer",
		ModelName:  modelName,
	}), poolDepth, nil
}

// rerankerEnabled reads the explicit on switch. Enablement is deliberately not
// inferred from whether the other reranker settings happen to be present.
func rerankerEnabled() bool {
	return strings.EqualFold(strings.TrimSpace(os.Getenv("ENABLE_RERANKER")), "true")
}

// resolveRerankerPoolDepth validates RERANKER_CANDIDATE_POOL. A value that
// cannot be honoured is an error rather than a fallback, because a pool running
// at the default when the operator asked for something else is invisible once
// the server is up.
func resolveRerankerPoolDepth(raw string) (int, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return mcptools.DefaultRerankerPool, nil
	}

	poolDepth, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("RERANKER_CANDIDATE_POOL must be a number, got %q", raw)
	}
	if poolDepth <= 0 {
		return 0, fmt.Errorf("RERANKER_CANDIDATE_POOL must be positive, got %d", poolDepth)
	}
	if poolDepth > mcptools.MaxRerankerPool {
		return 0, fmt.Errorf("RERANKER_CANDIDATE_POOL is %d, which exceeds the maximum of %d",
			poolDepth, mcptools.MaxRerankerPool)
	}
	return poolDepth, nil
}

func newStatusQuerier(t filestatus.StatusQuerierType) (filestatus.StageQuerier, error) {
	switch t {
	case filestatus.StatusQuerierTypeSnowflake:
		return &snowflake.SnowflakeQuerier{}, nil
	default:
		return nil, fmt.Errorf("unsupported status provider %q", t)
	}
}

func healthHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}
