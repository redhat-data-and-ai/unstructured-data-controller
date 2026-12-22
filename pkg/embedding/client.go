package embedding

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/httpclient"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	HTTPClientTimeout = 60 * time.Second
)

type EmbeddingGenerator interface {
	GenerateEmbeddings(ctx context.Context, inputs []string, encodingFormat string) (*EmbeddingResult, error)
}

// EmbeddingResult holds the embedding vectors and count returned by GenerateEmbeddings.
type EmbeddingResult struct {
	Embeddings [][]float64
	Count      int
}

// APIError is a non-2xx response from the embedding API.
type APIError struct {
	StatusCode int
	Body       string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("API returned status %d: %s", e.StatusCode, e.Body)
}

// InputRejected reports whether the API refused the request because of what
// was in it, rather than because of who asked or where it went.
//
// Only these statuses justify dropping an input. A 401 or a 404 is equally
// permanent but says nothing about any one input, and a caller that reads it
// as one discards every input it has.
func (e *APIError) InputRejected() bool {
	switch e.StatusCode {
	case http.StatusBadRequest,
		http.StatusRequestEntityTooLarge,
		http.StatusUnprocessableEntity:
		return true
	default:
		return false
	}
}

// ErrUnreachable marks a request that got no response from the embedding API.
var ErrUnreachable = errors.New("embedding API unreachable")

// Unavailable reports whether err means the embedding API is not serving
// requests at all (unreachable, 429 or 5xx), so the next request would fail
// the same way.
func Unavailable(err error) bool {
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		return apiErr.StatusCode == http.StatusTooManyRequests || apiErr.StatusCode >= http.StatusInternalServerError
	}
	return errors.Is(err, ErrUnreachable)
}

// EmbeddingRequest is the JSON body for the embedding API (OpenAI-compatible).
type EmbeddingRequest struct {
	Model          string   `json:"model"`
	Input          []string `json:"input"`
	EncodingFormat string   `json:"encoding_format,omitempty"`
}

// EmbeddingData is a single embedding entry in the API response.
type EmbeddingData struct {
	Embedding []float64 `json:"embedding"`
}

// EmbeddingResponse is the JSON response from the embedding API.
type EmbeddingResponse struct {
	Data []EmbeddingData `json:"data"`
}

// HTTPClientConfig configures the HTTP embedding client.
type HTTPClientConfig struct {
	Endpoint   string
	AuthFormat string
	APIKey     string `json:"-"` // Kept out of JSON-encoded logs.
	ModelName  string
	// RetryPolicy overrides httpclient.DefaultPolicy; nil means the default.
	RetryPolicy *httpclient.Policy
}

type HTTPClient struct {
	Client httpclient.Client
	Config *HTTPClientConfig
}

// NewHTTPClient creates an embedding HTTP client with automatic retry on
// transient errors (429, 5xx). Retries are safe because embedding generation
// is idempotent (same input always produces the same output), though retries
// may increase API costs if the provider charges per-call.
func NewHTTPClient(config *HTTPClientConfig) *HTTPClient {
	return &HTTPClient{
		Client: httpclient.New(HTTPClientTimeout, httpclient.PolicyOrDefault(config.RetryPolicy)),
		Config: config,
	}
}

// createHTTPRequest creates an HTTP request with auth header set from format and api key.
func (c *HTTPClient) createHTTPRequest(
	ctx context.Context, method, endpoint string, payload []byte,
) (*http.Request, error) {
	var body io.Reader
	if len(payload) > 0 {
		body = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, body)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if c.Config.APIKey != "" && c.Config.AuthFormat != "" {
		req.Header.Set("Authorization", fmt.Sprintf("%s %s", c.Config.AuthFormat, c.Config.APIKey))
	}
	return req, nil
}

func (c *HTTPClient) GenerateEmbeddings(
	ctx context.Context, inputs []string, encodingFormat string,
) (*EmbeddingResult, error) {
	logger := log.FromContext(ctx)
	if len(inputs) == 0 {
		logger.Info("no inputs provided")
		return &EmbeddingResult{Embeddings: nil, Count: 0}, nil
	}

	payload, err := json.Marshal(EmbeddingRequest{
		Input:          inputs,
		EncodingFormat: encodingFormat,
		Model:          c.Config.ModelName,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to marshal embedding request: %w", err)
	}

	logger.Info("sending embedding request")
	req, err := c.createHTTPRequest(ctx, http.MethodPost, c.Config.Endpoint, payload)
	if err != nil {
		return nil, err
	}

	resp, err := c.Client.Do(req)
	if err != nil {
		// A timeout is about this request, which may just be too large, so it
		// is not reported as the API being down and later files still run.
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			return nil, fmt.Errorf("embedding request timed out: %w", err)
		}
		return nil, fmt.Errorf("%w: %w", ErrUnreachable, err)
	}
	defer func() {
		if closeErr := resp.Body.Close(); closeErr != nil {
			logger.Error(closeErr, "failed to close embedding response body")
		}
	}()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read embedding response: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		return nil, &APIError{StatusCode: resp.StatusCode, Body: string(body)}
	}

	var embResp EmbeddingResponse
	if err := json.Unmarshal(body, &embResp); err != nil {
		return nil, fmt.Errorf("failed to decode embedding response: %w", err)
	}

	embeddings := make([][]float64, len(embResp.Data))
	for i := range embResp.Data {
		embeddings[i] = embResp.Data[i].Embedding
	}

	return &EmbeddingResult{
		Embeddings: embeddings,
		Count:      len(embeddings),
	}, nil
}
