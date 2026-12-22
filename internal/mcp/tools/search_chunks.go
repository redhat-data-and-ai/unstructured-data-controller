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
	"regexp"
	"regexp/syntax"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/auth"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/embedding"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/k8sclient"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/logger"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/snowflake"
)

const (
	searchTypeSemantic = "semantic"
	searchTypeKeyword  = "keyword"
	searchTypeHybrid   = "hybrid"

	// maxKeywords leaves room for one term's spelling and language variants.
	maxKeywords = 20
	// maxRawKeywords bounds entries read before deduplication, so one request
	// cannot make the handler validate an unbounded list.
	maxRawKeywords   = 2 * maxKeywords
	maxKeywordLength = 100
	maxRegexLength   = 256

	// snowflakeObjectNotAuthorized is Snowflake's "does not exist or not
	// authorized" error, which a retry cannot fix.
	snowflakeObjectNotAuthorized = 2003

	// searchQueryTimeout bounds each Snowflake query, so a slow pattern over a
	// large table returns an error instead of holding the request.
	searchQueryTimeout = 30 * time.Second
)

var (
	errQueryEmbedding = errors.New("generating query embedding")
	errSemanticSearch = errors.New("semantic search")
	errKeywordSearch  = errors.New("keyword search")
)

type searchChunksArgs struct {
	PipelineName   string       `json:"pipeline_name" jsonschema:"Name of the UnstructuredDataPipeline. If not known, call list_unstructured_data_pipelines_for_user first and pick the matching pipeline based on its description."`
	SearchType     string       `json:"search_type,omitempty" jsonschema:"semantic (default) finds chunks by meaning. keyword finds chunks containing exact terms or a pattern, and can page through every match. hybrid runs both and merges them."`
	Query          string       `json:"query,omitempty" jsonschema:"Natural-language question or description, embedded for semantic search. Required for semantic and hybrid; not accepted for keyword."`
	Keywords       []keywordArg `json:"keywords,omitempty" jsonschema:"What to look for, up to 20 distinct entries. A chunk matches if it matches any entry; chunks matching more entries rank higher. Required for keyword and hybrid; not accepted for semantic."`
	MinScore       *float64     `json:"min_score,omitempty" jsonschema:"Semantic search only: return only chunks whose cosine similarity score is at least this value, from -1 to 1. Combine with offset to page through every chunk above the threshold. Scores depend on the query, so a threshold that suits one query may be too strict or too loose for another."`
	FilePathFilter string       `json:"file_path_filter,omitempty" jsonschema:"Optional glob pattern to scope the search to files matching this path. Use * to match any path segment. Examples: '*/README.md', 'repo-name/docs/*'."`
	Limit          int          `json:"limit,omitempty" jsonschema:"Number of chunks to return per call. Defaults to 10 and is capped at 1000."`
	Offset         int          `json:"offset,omitempty" jsonschema:"Number of chunks to skip, to page through semantic or keyword results. Pass next_offset from the previous response. Not accepted for hybrid."`
}

// keywordArg is one entry of keywords. It matches a chunk containing term or
// in which regex occurs; either may be omitted, but not both.
type keywordArg struct {
	Term          string `json:"term,omitempty" jsonschema:"Text to find. By default a case-insensitive substring: 'repo' also matches 'report'. Set whole_word and case_sensitive to match it exactly. Up to 100 characters."`
	Regex         string `json:"regex,omitempty" jsonschema:"Regular expression, case-insensitive unless case_sensitive is set, that occurs somewhere in the chunk. With term, the entry matches a chunk that contains the term or matches the regex. Snowflake regex syntax: POSIX extended plus \\d \\s \\w \\b. No (?...) groups or flags, lazy quantifiers, backreferences, lookaround, \\p, \\A, \\z or \\Q. Up to 256 characters."`
	WholeWord     bool   `json:"whole_word,omitempty" jsonschema:"Match term only as a whole word, not inside a longer one: 'ABA' then matches 'ABA routing' but not 'abandon'. Requires term. Words are separated by anything other than letters, digits and underscores, so this does not suit Chinese, Japanese or Korean text."`
	CaseSensitive bool   `json:"case_sensitive,omitempty" jsonschema:"Match term and regex with case exactly as given: 'ABA' then does not match 'Aba'."`
}

// searchRequest is a validated searchChunksArgs.
type searchRequest struct {
	searchType string
	query      string
	keywords   []snowflake.KeywordTerm
	// filePattern is file_path_filter as a SQL LIKE pattern.
	filePattern    string
	minScore       *float64
	limit          int
	offset         int
	requestedLimit int
}

// searchTables names the views each leg reads.
type searchTables struct {
	embeddings    snowflake.Table
	keyword       snowflake.Table
	keywordSource snowflake.ChunkSource
}

type searchChunksResponse struct {
	SearchType string                  `json:"search_type"`
	Chunks     []snowflake.ChunkResult `json:"chunks"`
	// TotalMatches counts matching chunks across all pages. Keyword search only.
	TotalMatches *int `json:"total_matches,omitempty"`
	// HasMore and NextOffset are absent for hybrid, which is not paged.
	HasMore    *bool    `json:"has_more,omitempty"`
	NextOffset *int     `json:"next_offset,omitempty"`
	Notes      []string `json:"notes,omitempty"`
}

// chunkSearcher runs the two Snowflake searches; an interface so the
// orchestration can be tested without a warehouse.
type chunkSearcher interface {
	searchByVector(ctx context.Context, search snowflake.VectorSearch) ([]snowflake.ChunkResult, error)
	searchByKeywords(ctx context.Context, search snowflake.KeywordSearch) (snowflake.KeywordSearchResult, error)
}

// queryEmbedder turns a query into the vector literal a search binds.
type queryEmbedder interface {
	embedQuery(ctx context.Context, query string) (string, error)
}

type snowflakeSearcher struct {
	oauthToken string
}

func (s snowflakeSearcher) searchByVector(ctx context.Context, search snowflake.VectorSearch) ([]snowflake.ChunkResult, error) {
	return snowflake.SearchChunksByVector(ctx, s.oauthToken, search)
}

func (s snowflakeSearcher) searchByKeywords(ctx context.Context, search snowflake.KeywordSearch) (snowflake.KeywordSearchResult, error) {
	return snowflake.SearchChunksByKeywords(ctx, s.oauthToken, search)
}

type httpQueryEmbedder struct {
	client *embedding.HTTPClient
}

func (e httpQueryEmbedder) embedQuery(ctx context.Context, query string) (string, error) {
	result, err := e.client.GenerateEmbeddings(ctx, []string{query}, "float")
	if err != nil {
		return "", err
	}
	if result == nil || result.Count == 0 || len(result.Embeddings) == 0 {
		return "", errors.New("embedding API returned no vectors")
	}
	return formatVectorLiteral(result.Embeddings[0]), nil
}

// searchChunksInputSchema adds the search_type enum and the keywords bound,
// which struct tags cannot express, so a client sees them before calling.
func searchChunksInputSchema() (*jsonschema.Schema, error) {
	schema, err := jsonschema.For[searchChunksArgs](nil)
	if err != nil {
		return nil, fmt.Errorf("inferring search_chunks input schema: %w", err)
	}
	searchType, ok := schema.Properties["search_type"]
	if !ok {
		return nil, errors.New("search_chunks input schema has no search_type property")
	}
	searchType.Enum = []any{searchTypeSemantic, searchTypeKeyword, searchTypeHybrid}
	searchType.Default = json.RawMessage(`"` + searchTypeSemantic + `"`)

	keywords, ok := schema.Properties["keywords"]
	if !ok {
		return nil, errors.New("search_chunks input schema has no keywords property")
	}
	maxItems := maxRawKeywords
	keywords.MaxItems = &maxItems
	return schema, nil
}

// RegisterSearchChunks registers the search_chunks tool. It returns an error
// only when its input schema cannot be built, which is a programming error.
func RegisterSearchChunks(s *mcp.Server, k8sClient *k8sclient.Client, embeddingClient *embedding.HTTPClient) error {
	inputSchema, err := searchChunksInputSchema()
	if err != nil {
		return err
	}

	mcp.AddTool(s, &mcp.Tool{
		Name: "search_chunks",
		Description: `Search a pipeline's documents and return matching text chunks. Choose search_type:
- semantic (default): finds chunks by meaning, from a natural-language query. Best for questions and topics. Set min_score to return only chunks at or above a similarity threshold, and page with offset to collect all of them.
- keyword: finds chunks containing exact terms or matching patterns. Best for identifiers, codes, names, addresses and non-English terms, which semantic search misses. Covers every match: use total_matches, has_more and next_offset to page through all of them. Each keywords entry is a term, a regex, or both, as in [{"term": "password", "regex": "password\\s*[:=]"}, {"term": "ERR_4031"}, {"regex": "[A-Z]{2}\\d{2}[A-Z0-9]{11,30}"}]. Terms are case-insensitive substrings by default, so short terms also match inside longer words; for acronyms and codes such as "ABA", set "whole_word": true and "case_sensitive": true to match only the exact word.
- hybrid: runs semantic and keyword searches in parallel and merges them without duplicates, chunks found by both first. Needs both query and keywords. Returns the top results only and cannot be paged; use keyword search to see every keyword match.
Each chunk carries file_id and chunk_id, and keyword_matches counts the keywords entries it matched. In hybrid results, matched_by names the searches that found it. A term in a document's headings matches every chunk of that document, so group by file_id when you need documents rather than chunks.
Use the returned order; do not re-sort by score. "score" is cosine similarity and is absent on chunks only keyword search found.
Read any "notes" in the response: they say when a result is partial.
If the chunks are not enough, call get_processed_document with the same pipeline_name and a chunk's file_id for the full document, or get_citation_image with its chunk_id.
If pipeline_name is not known, call list_unstructured_data_pipelines_for_user first.
On error: report the exact error to the user and STOP. Do NOT retry with other pipelines.
On follow-up: if the user is not satisfied, ask them which pipeline to search. Do NOT automatically try other pipelines.`,
		InputSchema: inputSchema,
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args searchChunksArgs) (result *mcp.CallToolResult, _ any, _ error) {
		start := time.Now()
		username := ""
		if tokenInfo, ok := auth.TokenInfoFromContext(ctx); ok {
			username = tokenInfo.Username
		}
		ctx = logger.NewContext(ctx, uuid.NewString(), "search_chunks", username)
		log := logger.FromContext(ctx)
		defer func() { logRoundTrip(log, start, result) }()

		// Search terms can themselves be sensitive values, so only their shape
		// is logged.
		log.Info("tool invoked", "pipeline_name", args.PipelineName, "search_type", args.SearchType,
			"keyword_count", len(args.Keywords), "min_score_set", args.MinScore != nil,
			"limit", args.Limit, "offset", args.Offset)

		request, err := parseSearchRequest(args)
		if err != nil {
			return invalidArgumentsResult(log, err), nil, nil
		}

		if !isPipelineAllowed(ctx, args.PipelineName) {
			return toolError(log, "pipeline not in per-client allow-list", nil,
				fmt.Sprintf("Error: pipeline %q is not accessible in this session.", args.PipelineName)), nil, nil
		}

		oauthToken, ok := auth.AccessTokenFromContext(ctx)
		if !ok {
			return toolError(log, "oauth token not found in context", nil, errOAuthTokenNotFound), nil, nil
		}

		if k8sClient == nil {
			return toolError(log, "kubernetes client is nil", nil, "Error: kubernetes client is not initialized"), nil, nil
		}

		tables, notes, err := resolveSearchTables(ctx, k8sClient, args.PipelineName,
			request.searchType != searchTypeSemantic)
		if err != nil {
			return toolError(log, "failed to resolve pipeline tables", err,
				resolveErrorMessage(err, args.PipelineName)), nil, nil
		}

		response, err := runChunkSearch(ctx, request, tables, snowflakeSearcher{oauthToken: oauthToken},
			httpQueryEmbedder{client: embeddingClient})
		if err != nil {
			log.Error("search failed", append(searchErrorLogFields(err, request),
				"embeddings_table", tables.embeddings.Name, "keyword_table", tables.keyword.Name)...)
			return &mcp.CallToolResult{
				Content: []mcp.Content{&mcp.TextContent{Text: searchErrorMessage(err)}},
				IsError: true,
			}, nil, nil
		}

		response.Notes = append(notes, response.Notes...)
		if request.requestedLimit > maxChunkLimit {
			response.Notes = append(response.Notes, fmt.Sprintf(
				"limit=%d exceeds the maximum of %d, so at most %d chunks are returned per call.",
				request.requestedLimit, maxChunkLimit, maxChunkLimit))
		}

		jsonBytes, err := json.Marshal(response)
		if err != nil {
			return toolError(log, "failed to marshal result", err, "Error: the search result could not be encoded."), nil, nil
		}

		log.Info("completed successfully", "pipeline", args.PipelineName, "search_type", request.searchType,
			"chunks_found", len(response.Chunks), "notes", len(response.Notes))

		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(jsonBytes)}},
		}, nil, nil
	})
	return nil
}

// logRoundTrip logs how long a call took from arrival to response. It runs on
// every exit path, so slow calls show up whether they succeeded or failed.
func logRoundTrip(log *slog.Logger, start time.Time, result *mcp.CallToolResult) {
	log.Info("tool finished", "duration_ms", time.Since(start).Milliseconds(),
		"is_error", result == nil || result.IsError)
}

// invalidArgumentsResult returns a validation error to the caller without
// logging it, since the message can quote the caller's search terms.
func invalidArgumentsResult(log *slog.Logger, err error) *mcp.CallToolResult {
	log.Info("invalid search_chunks arguments")
	return &mcp.CallToolResult{
		Content: []mcp.Content{&mcp.TextContent{Text: "Error: " + err.Error()}},
		IsError: true,
	}
}

// parseSearchRequest validates the arguments. Its errors describe only the
// caller's own input, so they are safe to return to the caller.
func parseSearchRequest(args searchChunksArgs) (searchRequest, error) {
	if args.PipelineName == "" {
		return searchRequest{}, errors.New("pipeline_name is required. Call list_unstructured_data_pipelines_for_user first to get the pipeline name")
	}

	searchType := args.SearchType
	if searchType == "" {
		searchType = searchTypeSemantic
	}

	request := searchRequest{
		searchType:     searchType,
		query:          strings.TrimSpace(args.Query),
		filePattern:    convertFileGlobToSQL(args.FilePathFilter),
		minScore:       args.MinScore,
		limit:          resolveLimit(args.Limit),
		offset:         args.Offset,
		requestedLimit: args.Limit,
	}

	if request.offset < 0 {
		return searchRequest{}, fmt.Errorf("offset must not be negative, got %d", request.offset)
	}
	if request.minScore != nil {
		if searchType != searchTypeSemantic {
			return searchRequest{}, errors.New("min_score applies only to semantic search")
		}
		if *request.minScore < -1 || *request.minScore > 1 {
			return searchRequest{}, fmt.Errorf("min_score must be between -1 and 1, got %v", *request.minScore)
		}
	}

	keywords, err := normalizeKeywords(args.Keywords)
	if err != nil {
		return searchRequest{}, err
	}
	request.keywords = keywords

	switch searchType {
	case searchTypeSemantic:
		if request.query == "" {
			return searchRequest{}, errors.New("query is required for semantic search")
		}
		if len(request.keywords) > 0 {
			return searchRequest{}, errors.New("keywords apply only to keyword and hybrid search; set search_type accordingly")
		}
	case searchTypeKeyword:
		if request.query != "" {
			return searchRequest{}, errors.New("query is not used by keyword search; pass the terms as keywords, or use search_type hybrid")
		}
		if len(request.keywords) == 0 {
			return searchRequest{}, errors.New("keyword search needs at least one keywords entry")
		}
	case searchTypeHybrid:
		if request.query == "" || len(request.keywords) == 0 {
			return searchRequest{}, errors.New("hybrid search needs both query and keywords")
		}
		if request.offset > 0 {
			return searchRequest{}, errors.New("hybrid search cannot be paged; use keyword search with offset to see every keyword match")
		}
	default:
		return searchRequest{}, fmt.Errorf("search_type must be %q, %q or %q", searchTypeSemantic, searchTypeKeyword, searchTypeHybrid)
	}
	return request, nil
}

// normalizeKeywords validates the entries, trims terms and drops repeats,
// comparing terms case-insensitively unless the entry is case-sensitive.
func normalizeKeywords(raw []keywordArg) ([]snowflake.KeywordTerm, error) {
	if len(raw) > maxRawKeywords {
		return nil, fmt.Errorf("at most %d keywords entries may be sent, got %d", maxRawKeywords, len(raw))
	}
	seen := make(map[snowflake.KeywordTerm]bool, len(raw))
	keywords := make([]snowflake.KeywordTerm, 0, len(raw))
	for i, entry := range raw {
		term := strings.TrimSpace(entry.Term)
		if term == "" && entry.Regex == "" {
			return nil, fmt.Errorf("keywords entry %d needs a term, a regex, or both", i)
		}
		if utf8.RuneCountInString(term) > maxKeywordLength {
			return nil, fmt.Errorf("keywords entry %d: term must be at most %d characters", i, maxKeywordLength)
		}
		if entry.WholeWord && term == "" {
			return nil, fmt.Errorf("keywords entry %d: whole_word applies to a term, and this entry has none", i)
		}
		keyword := snowflake.KeywordTerm{
			Term: term, Regex: entry.Regex, WholeWord: entry.WholeWord, CaseSensitive: entry.CaseSensitive,
		}
		folded := keyword
		if !keyword.CaseSensitive {
			folded.Term = strings.ToLower(term)
		}
		if seen[folded] {
			continue
		}
		seen[folded] = true
		// Validated after deduplication, so each distinct regex compiles once.
		if err := validateRegex(entry.Regex); err != nil {
			return nil, fmt.Errorf("keywords entry %d: %w", i, err)
		}
		keywords = append(keywords, keyword)
	}
	if len(keywords) > maxKeywords {
		return nil, fmt.Errorf("at most %d distinct keywords entries are allowed, got %d", maxKeywords, len(keywords))
	}
	return keywords, nil
}

// validateRegex requires a pattern that both Go's RE2 engine and Snowflake
// accept. RE2 rejects backreferences, which can make a backtracking engine run
// in exponential time; Snowflake takes POSIX ERE plus \d \s \w \b, so RE2
// syntax beyond that would pass here and then fail in the warehouse.
func validateRegex(pattern string) error {
	if pattern == "" {
		return nil
	}
	if utf8.RuneCountInString(pattern) > maxRegexLength {
		return fmt.Errorf("regex must be at most %d characters", maxRegexLength)
	}
	if _, err := regexp.Compile(pattern); err != nil {
		return fmt.Errorf("regex is not valid: %w", err)
	}
	return checkSnowflakeSyntax(pattern)
}

// checkSnowflakeSyntax rejects RE2 constructs Snowflake does not support: any
// (?...) group or flag, lazy quantifiers, and the \p \P \A \z \Q \E escapes.
// The pattern has already compiled, so it is well formed.
func checkSnowflakeSyntax(pattern string) error {
	inClass := false
	for i := 0; i < len(pattern); i++ {
		switch {
		case pattern[i] == '\\':
			if i+1 < len(pattern) && strings.IndexByte("pPAzQE", pattern[i+1]) >= 0 {
				return fmt.Errorf("regex uses \\%c, which Snowflake does not support", pattern[i+1])
			}
			i++
		case inClass:
			if strings.HasPrefix(pattern[i:], "[:") {
				if end := strings.Index(pattern[i+2:], ":]"); end >= 0 {
					i += end + 3
				}
				continue
			}
			if pattern[i] == ']' {
				inClass = false
			}
		case pattern[i] == '[':
			inClass = true
			// A ']' first in a class, after an optional '^', is literal.
			if strings.HasPrefix(pattern[i+1:], "^]") {
				i += 2
			} else if strings.HasPrefix(pattern[i+1:], "]") {
				i++
			}
		case pattern[i] == '(' && strings.HasPrefix(pattern[i+1:], "?"):
			return errors.New("regex uses a (?...) group or flag, which Snowflake does not support; use a plain (...) group")
		default:
		}
	}

	parsed, err := syntax.Parse(pattern, syntax.Perl)
	if err != nil {
		return fmt.Errorf("regex is not valid: %w", err)
	}
	if hasLazyQuantifier(parsed) {
		return errors.New("regex uses a lazy quantifier such as *? or +?, which Snowflake does not support")
	}
	return nil
}

func hasLazyQuantifier(node *syntax.Regexp) bool {
	switch node.Op {
	case syntax.OpStar, syntax.OpPlus, syntax.OpQuest, syntax.OpRepeat:
		if node.Flags&syntax.NonGreedy != 0 {
			return true
		}
	default:
	}
	for _, sub := range node.Sub {
		if hasLazyQuantifier(sub) {
			return true
		}
	}
	return false
}

// searchConfigResolver reads the tables a pipeline's searches use.
type searchConfigResolver interface {
	GetPipelineSearchQueryConfigs(ctx context.Context, name string) (*k8sclient.SearchQueryConfigs, error)
}

// resolveSearchTables finds the embeddings view and, when keyword search will
// run, the view it reads: the chunks view the embeddings were built from, which
// also holds chunks never embedded. Without one, keyword search falls back to
// the embeddings view with a note saying so.
func resolveSearchTables(
	ctx context.Context, resolver searchConfigResolver, pipelineName string, needsKeyword bool,
) (searchTables, []string, error) {
	configs, err := resolver.GetPipelineSearchQueryConfigs(ctx, pipelineName)
	if err != nil {
		return searchTables{}, nil, err
	}
	embeddings, err := snowflakeTable(&configs.Embeddings)
	if err != nil {
		return searchTables{}, nil, err
	}
	if !needsKeyword {
		return searchTables{embeddings: embeddings}, nil, nil
	}
	if configs.Chunks == nil {
		return searchTables{embeddings: embeddings, keyword: embeddings, keywordSource: snowflake.ChunkSourceEmbeddings},
			[]string{keywordFallbackNote}, nil
	}
	chunks, err := snowflakeTable(configs.Chunks)
	if err != nil {
		return searchTables{}, nil, err
	}
	return searchTables{embeddings: embeddings, keyword: chunks, keywordSource: snowflake.ChunkSourceChunks}, nil, nil
}

// resolveErrorMessage tells a missing pipeline from one that cannot be
// searched, since the caller fixes the first and an administrator the second.
func resolveErrorMessage(err error, pipelineName string) string {
	switch {
	case errors.Is(err, k8sclient.ErrPipelineNotFound):
		return fmt.Sprintf("Error: there is no pipeline named %q. Please verify the pipeline name is correct.", pipelineName)
	case errors.Is(err, k8sclient.ErrNoQueryConfig):
		return fmt.Sprintf("Error: pipeline %q has no embeddings table configured, so it cannot be searched.", pipelineName)
	default:
		return fmt.Sprintf("Error: pipeline %q cannot be searched. Ask an administrator to check its configuration.", pipelineName)
	}
}

const keywordFallbackNote = "This pipeline exposes no chunks table, so keyword search covered embedded chunks only: " +
	"chunks the embedding model refused or has not reached yet are not searched."

func snowflakeTable(queryConfig *k8sclient.QueryConfig) (snowflake.Table, error) {
	if queryConfig.Database == "" || queryConfig.Schema == "" || queryConfig.Table == "" {
		return snowflake.Table{}, fmt.Errorf("incomplete query config: database %q, schema %q, table %q",
			queryConfig.Database, queryConfig.Schema, queryConfig.Table)
	}
	return snowflake.Table{
		Database: strings.ToUpper(strings.ReplaceAll(queryConfig.Database, "-", "_")),
		Schema:   strings.ToUpper(queryConfig.Schema),
		Name:     strings.ToUpper(queryConfig.Table),
	}, nil
}

// runChunkSearch runs the search a request asks for. The keyword fallback
// note, when one applies, is added by the caller.
func runChunkSearch(
	ctx context.Context, request searchRequest, tables searchTables, searcher chunkSearcher, embedder queryEmbedder,
) (searchChunksResponse, error) {
	switch request.searchType {
	case searchTypeKeyword:
		return runKeywordSearch(ctx, request, tables, searcher)
	case searchTypeHybrid:
		return runHybridSearch(ctx, request, tables, searcher, embedder)
	default:
		return runSemanticSearch(ctx, request, tables, searcher, embedder)
	}
}

// Pages ask for one row more than they return; its presence answers has_more.
func runSemanticSearch(
	ctx context.Context, request searchRequest, tables searchTables, searcher chunkSearcher, embedder queryEmbedder,
) (searchChunksResponse, error) {
	chunks, err := semanticLeg(ctx, request, tables, searcher, embedder, request.limit+1, request.offset)
	if err != nil {
		return searchChunksResponse{}, err
	}
	response := searchChunksResponse{SearchType: searchTypeSemantic}
	response.Chunks, response.HasMore, response.NextOffset = page(chunks, request.limit, request.offset)
	return response, nil
}

func runKeywordSearch(
	ctx context.Context, request searchRequest, tables searchTables, searcher chunkSearcher,
) (searchChunksResponse, error) {
	result, err := keywordLeg(ctx, request, tables, searcher, request.limit+1, request.offset)
	if err != nil {
		return searchChunksResponse{}, err
	}
	response := searchChunksResponse{SearchType: searchTypeKeyword}
	response.Chunks, response.HasMore, response.NextOffset = page(result.Chunks, request.limit, request.offset)
	// The total is read from the returned rows, so a page past the end has none
	// to report; zero there would read as "nothing matched".
	if len(result.Chunks) == 0 && request.offset > 0 {
		response.Notes = append(response.Notes, fmt.Sprintf(
			"offset %d is past the last match, so this page is empty and the total is unknown here. Search again from offset 0 for the total.",
			request.offset))
		return response, nil
	}
	response.TotalMatches = &result.TotalMatches
	return response, nil
}

// runHybridSearch runs both legs at once. Losing one leg degrades the answer
// rather than refusing it, with a note so the caller knows it is one-sided.
func runHybridSearch(
	ctx context.Context, request searchRequest, tables searchTables, searcher chunkSearcher, embedder queryEmbedder,
) (searchChunksResponse, error) {
	var (
		wait                    sync.WaitGroup
		semanticChunks          []snowflake.ChunkResult
		keywordResult           snowflake.KeywordSearchResult
		semanticErr, keywordErr error
	)
	wait.Go(func() {
		semanticChunks, semanticErr = semanticLeg(ctx, request, tables, searcher, embedder, request.limit, 0)
	})
	wait.Go(func() {
		keywordResult, keywordErr = keywordLeg(ctx, request, tables, searcher, request.limit, 0)
	})
	wait.Wait()

	response := searchChunksResponse{SearchType: searchTypeHybrid}
	switch {
	case semanticErr != nil && keywordErr != nil:
		return searchChunksResponse{}, errors.Join(semanticErr, keywordErr)
	case semanticErr != nil:
		logger.FromContext(ctx).Error("hybrid semantic leg failed, returning keyword results",
			searchErrorLogFields(semanticErr, request)...)
		response.Notes = append(response.Notes,
			"Semantic search failed, so these results come from keyword search alone.")
	case keywordErr != nil:
		logger.FromContext(ctx).Error("hybrid keyword leg failed, returning semantic results",
			searchErrorLogFields(keywordErr, request)...)
		response.Notes = append(response.Notes,
			"Keyword search failed, so these results come from semantic search alone.")
	default:
		// Both legs succeeded.
	}

	response.Chunks = mergeHybrid(semanticChunks, keywordResult.Chunks, request.limit)
	return response, nil
}

func semanticLeg(
	ctx context.Context, request searchRequest, tables searchTables, searcher chunkSearcher, embedder queryEmbedder,
	limit, offset int,
) ([]snowflake.ChunkResult, error) {
	vectorLiteral, err := embedder.embedQuery(ctx, request.query)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errQueryEmbedding, err)
	}
	ctx, cancel := context.WithTimeout(ctx, searchQueryTimeout)
	defer cancel()
	chunks, err := searcher.searchByVector(ctx, snowflake.VectorSearch{
		Table: tables.embeddings, VectorLiteral: vectorLiteral, FilePattern: request.filePattern,
		MinScore: request.minScore, Limit: limit, Offset: offset,
	})
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errSemanticSearch, err)
	}
	return chunks, nil
}

func keywordLeg(
	ctx context.Context, request searchRequest, tables searchTables, searcher chunkSearcher, limit, offset int,
) (snowflake.KeywordSearchResult, error) {
	ctx, cancel := context.WithTimeout(ctx, searchQueryTimeout)
	defer cancel()
	result, err := searcher.searchByKeywords(ctx, snowflake.KeywordSearch{
		Table: tables.keyword, Source: tables.keywordSource, Terms: request.keywords,
		FilePattern: request.filePattern, Limit: limit, Offset: offset,
	})
	if err != nil {
		return snowflake.KeywordSearchResult{}, fmt.Errorf("%w: %w", errKeywordSearch, err)
	}
	return result, nil
}

// page trims the probe row fetched beyond limit and reports whether it existed.
func page(chunks []snowflake.ChunkResult, limit, offset int) ([]snowflake.ChunkResult, *bool, *int) {
	hasMore := len(chunks) > limit
	if hasMore {
		chunks = chunks[:limit]
	}
	if chunks == nil {
		chunks = []snowflake.ChunkResult{}
	}
	if !hasMore {
		return chunks, &hasMore, nil
	}
	nextOffset := offset + limit
	return chunks, &hasMore, &nextOffset
}

// chunkKey identifies a chunk across both legs. A row written before chunk
// IDs existed falls back to its file and position.
func chunkKey(chunk snowflake.ChunkResult) string {
	if chunk.ChunkKey != "" {
		return chunk.ChunkKey
	}
	if chunk.ChunkID != "" {
		return chunk.ChunkID
	}
	return chunk.FileID + "#" + chunk.ChunkIndex
}

// mergeHybrid deduplicates the two legs' results. Chunks both legs found come
// first, in semantic order; the rest alternate between the legs, each keeping
// its own order. A chunk found by both keeps the semantic row, which carries
// the cosine score, plus the keyword match count.
func mergeHybrid(semanticChunks, keywordChunks []snowflake.ChunkResult, limit int) []snowflake.ChunkResult {
	keywordByKey := make(map[string]snowflake.ChunkResult, len(keywordChunks))
	for _, chunk := range keywordChunks {
		if _, seen := keywordByKey[chunkKey(chunk)]; !seen {
			keywordByKey[chunkKey(chunk)] = chunk
		}
	}

	var both, semanticOnly, keywordOnly []snowflake.ChunkResult
	semanticKeys := make(map[string]bool, len(semanticChunks))
	for _, chunk := range semanticChunks {
		key := chunkKey(chunk)
		if semanticKeys[key] {
			continue
		}
		semanticKeys[key] = true
		if keywordChunk, found := keywordByKey[key]; found {
			chunk.KeywordMatches = keywordChunk.KeywordMatches
			chunk.MatchedBy = []string{searchTypeSemantic, searchTypeKeyword}
			both = append(both, chunk)
			continue
		}
		chunk.MatchedBy = []string{searchTypeSemantic}
		semanticOnly = append(semanticOnly, chunk)
	}

	keywordKeys := make(map[string]bool, len(keywordChunks))
	for _, chunk := range keywordChunks {
		key := chunkKey(chunk)
		if semanticKeys[key] || keywordKeys[key] {
			continue
		}
		keywordKeys[key] = true
		chunk.MatchedBy = []string{searchTypeKeyword}
		keywordOnly = append(keywordOnly, chunk)
	}

	merged := make([]snowflake.ChunkResult, 0, min(limit, len(both)+len(semanticOnly)+len(keywordOnly)))
	merged = append(merged, both...)
	for i := 0; i < len(semanticOnly) || i < len(keywordOnly); i++ {
		if i < len(semanticOnly) {
			merged = append(merged, semanticOnly[i])
		}
		if i < len(keywordOnly) {
			merged = append(merged, keywordOnly[i])
		}
	}
	if len(merged) > limit {
		merged = merged[:limit]
	}
	return merged
}

// searchErrorMessage names the step that failed without repeating the
// underlying error, which can quote internal detail or the caller's terms.
func searchErrorMessage(err error) string {
	queryErr, isQueryErr := snowflake.AsQueryError(err)
	switch {
	// An HTTP client timeout also matches DeadlineExceeded, and advice about the
	// query deadline cannot help an embedding call that timed out.
	case errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, errQueryEmbedding):
		return fmt.Sprintf("Error: the search took longer than %s and was stopped. Narrow it with file_path_filter, more specific terms or simpler regexes.", searchQueryTimeout)
	case isQueryErr && queryErr.Code == snowflakeObjectNotAuthorized:
		return "Error: this pipeline's search tables do not exist or you are not authorized to read them. Retrying will not help."
	case isQueryErr:
		return fmt.Sprintf("Error: Snowflake rejected the search (error %d). Retrying the same search will not help.", queryErr.Code)
	case errors.Is(err, errQueryEmbedding) && !errors.Is(err, errKeywordSearch):
		return "Error: the query could not be embedded for semantic search. This is not the same as no matches, so it is worth retrying."
	default:
		return "Error: the search failed. This is not the same as no matches, so it is worth retrying."
	}
}

// searchErrorLogFields describes a failed search for the log without the
// caller's terms. A Snowflake error is logged by code alone, since its message
// can quote a bound value in any form; anything else is redacted.
func searchErrorLogFields(err error, request searchRequest) []any {
	if queryErr, ok := snowflake.AsQueryError(err); ok {
		return []any{"snowflake_error_code", queryErr.Code, "sql_state", queryErr.SQLState, "query_id", queryErr.QueryID}
	}
	return []any{"error", redactSearchTerms(err.Error(), request)}
}

// redactSearchTerms removes the caller's search terms from a message, longest
// first so a term inside a longer one cannot leave the rest behind. JSON-escaped
// forms are removed too, since an embedding API error can echo the query as JSON.
func redactSearchTerms(message string, request searchRequest) string {
	raw := make([]string, 0, 1+2*len(request.keywords))
	raw = append(raw, request.query)
	for _, keyword := range request.keywords {
		raw = append(raw, keyword.Term, keyword.Regex)
	}
	terms := make([]string, 0, 2*len(raw))
	for _, term := range raw {
		if term == "" {
			continue
		}
		terms = append(terms, term)
		encoded, err := json.Marshal(term)
		if err != nil {
			continue
		}
		if escaped := string(encoded[1 : len(encoded)-1]); escaped != term {
			terms = append(terms, escaped)
		}
	}
	sort.Slice(terms, func(i, j int) bool { return len(terms[i]) > len(terms[j]) })
	for _, term := range terms {
		message = strings.ReplaceAll(message, term, "[redacted]")
	}
	return message
}
