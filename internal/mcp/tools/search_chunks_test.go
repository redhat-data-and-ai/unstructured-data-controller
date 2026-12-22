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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/snowflakedb/gosnowflake"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/k8sclient"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/snowflake"
)

func terms(values ...string) []keywordArg {
	entries := make([]keywordArg, len(values))
	for i, value := range values {
		entries[i] = keywordArg{Term: value}
	}
	return entries
}

func TestParseSearchRequest(t *testing.T) {
	tooManyKeywords := make([]keywordArg, maxKeywords+1)
	wantCapped := make([]snowflake.KeywordTerm, maxKeywords)
	for i := range tooManyKeywords {
		tooManyKeywords[i] = keywordArg{Term: fmt.Sprintf("term%d", i)}
		if i < maxKeywords {
			wantCapped[i] = snowflake.KeywordTerm{Term: fmt.Sprintf("term%d", i)}
		}
	}
	// Repeats that differ only in a term's case count once, so this stays within the cap.
	repeatedKeywords := append(append([]keywordArg{}, tooManyKeywords[:maxKeywords]...),
		keywordArg{Term: "TERM0"}, keywordArg{Term: "Term1"})

	tests := []struct {
		name    string
		args    searchChunksArgs
		want    searchRequest
		wantErr string
	}{
		{
			name: "search_type defaults to semantic",
			args: searchChunksArgs{PipelineName: "docs", Query: "  how do I install it  "},
			want: searchRequest{
				searchType: searchTypeSemantic, query: "how do I install it",
				keywords: []snowflake.KeywordTerm{}, limit: defaultChunkLimit,
			},
		},
		{
			name: "case-sensitive entries keep case and are not folded together",
			args: searchChunksArgs{PipelineName: "docs", SearchType: "keyword", Keywords: []keywordArg{
				{Term: "ABA", WholeWord: true, CaseSensitive: true},
				{Term: "aba", WholeWord: true, CaseSensitive: true},
				{Term: "ABA", WholeWord: true, CaseSensitive: true},
				{Term: "Aba"},
				{Term: "aBA"},
			}},
			want: searchRequest{searchType: searchTypeKeyword, keywords: []snowflake.KeywordTerm{
				{Term: "ABA", WholeWord: true, CaseSensitive: true},
				{Term: "aba", WholeWord: true, CaseSensitive: true},
				{Term: "Aba"},
			}, limit: defaultChunkLimit},
		},
		{
			name: "whole_word needs a term",
			args: searchChunksArgs{PipelineName: "docs", SearchType: "keyword", Keywords: []keywordArg{
				{Regex: "ERR-[0-9]+", WholeWord: true},
			}},
			wantErr: "keywords entry 0: whole_word applies to a term, and this entry has none",
		},
		{
			name: "keyword search trims terms and drops case-insensitive repeats",
			args: searchChunksArgs{
				PipelineName: "docs", SearchType: "keyword", Keywords: terms(" ERR_4031 ", "err_4031", "Timeout"),
				FilePathFilter: "2024-03-*", Limit: maxChunkLimit + 500, Offset: 100,
			},
			want: searchRequest{
				searchType:  searchTypeKeyword,
				keywords:    []snowflake.KeywordTerm{{Term: "ERR_4031"}, {Term: "Timeout"}},
				filePattern: "2024-03-%", limit: maxChunkLimit, offset: 100, requestedLimit: maxChunkLimit + 500,
			},
		},
		{
			name: "each entry carries its own regex, with or without a term",
			args: searchChunksArgs{PipelineName: "docs", SearchType: "keyword", Keywords: []keywordArg{
				{Term: "password", Regex: `password\s*[:=]`}, {Regex: `[A-Z]{2}\d{2}`},
				{Term: "PASSWORD", Regex: `other`},
			}},
			want: searchRequest{searchType: searchTypeKeyword, keywords: []snowflake.KeywordTerm{
				{Term: "password", Regex: `password\s*[:=]`}, {Regex: `[A-Z]{2}\d{2}`},
				{Term: "PASSWORD", Regex: `other`},
			}, limit: defaultChunkLimit},
		},
		{
			name: "hybrid search takes a query and keywords",
			args: searchChunksArgs{PipelineName: "docs", SearchType: "hybrid", Query: "outage", Keywords: terms("INC-1")},
			want: searchRequest{
				searchType: searchTypeHybrid, query: "outage",
				keywords: []snowflake.KeywordTerm{{Term: "INC-1"}}, limit: defaultChunkLimit,
			},
		},
		{
			name: "repeats do not count towards the cap",
			args: searchChunksArgs{PipelineName: "docs", SearchType: "keyword", Keywords: repeatedKeywords},
			want: searchRequest{searchType: searchTypeKeyword, keywords: wantCapped, limit: defaultChunkLimit},
		},
		{
			name: "semantic search takes a score threshold",
			args: searchChunksArgs{PipelineName: "docs", Query: "install", MinScore: floatPointer(0.6)},
			want: searchRequest{
				searchType: searchTypeSemantic, query: "install", keywords: []snowflake.KeywordTerm{},
				minScore: floatPointer(0.6), limit: defaultChunkLimit,
			},
		},
		{
			name: "a zero threshold is a real threshold, not an absent one",
			args: searchChunksArgs{PipelineName: "docs", Query: "install", MinScore: floatPointer(0)},
			want: searchRequest{
				searchType: searchTypeSemantic, query: "install", keywords: []snowflake.KeywordTerm{},
				minScore: floatPointer(0), limit: defaultChunkLimit,
			},
		},
		{
			name:    "a threshold above the cosine range is refused",
			args:    searchChunksArgs{PipelineName: "docs", Query: "install", MinScore: floatPointer(1.2)},
			wantErr: "min_score must be between -1 and 1, got 1.2",
		},
		{
			name:    "a threshold below the cosine range is refused",
			args:    searchChunksArgs{PipelineName: "docs", Query: "install", MinScore: floatPointer(-1.5)},
			wantErr: "min_score must be between -1 and 1, got -1.5",
		},
		{
			name: "keyword search refuses a threshold",
			args: searchChunksArgs{
				PipelineName: "docs", SearchType: "keyword", Keywords: terms("helm"), MinScore: floatPointer(0.5),
			},
			wantErr: "min_score applies only to semantic search",
		},
		{
			name: "hybrid search refuses a threshold",
			args: searchChunksArgs{
				PipelineName: "docs", SearchType: "hybrid", Query: "install", Keywords: terms("helm"),
				MinScore: floatPointer(0.5),
			},
			wantErr: "min_score applies only to semantic search",
		},
		{
			name:    "pipeline_name is required",
			args:    searchChunksArgs{Query: "install"},
			wantErr: "pipeline_name is required. Call list_unstructured_data_pipelines_for_user first to get the pipeline name",
		},
		{
			name:    "an unknown search_type is refused",
			args:    searchChunksArgs{PipelineName: "docs", SearchType: "fuzzy", Query: "install"},
			wantErr: `search_type must be "semantic", "keyword" or "hybrid"`,
		},
		{
			name:    "semantic search needs a query",
			args:    searchChunksArgs{PipelineName: "docs", Query: "   "},
			wantErr: "query is required for semantic search",
		},
		{
			name:    "semantic search refuses keywords rather than ignoring them",
			args:    searchChunksArgs{PipelineName: "docs", Query: "install", Keywords: terms("helm")},
			wantErr: "keywords apply only to keyword and hybrid search; set search_type accordingly",
		},
		{
			name:    "keyword search needs an entry",
			args:    searchChunksArgs{PipelineName: "docs", SearchType: "keyword"},
			wantErr: "keyword search needs at least one keywords entry",
		},
		{
			name:    "keyword search refuses a query",
			args:    searchChunksArgs{PipelineName: "docs", SearchType: "keyword", Query: "install", Keywords: terms("helm")},
			wantErr: "query is not used by keyword search; pass the terms as keywords, or use search_type hybrid",
		},
		{
			name:    "hybrid search needs keywords",
			args:    searchChunksArgs{PipelineName: "docs", SearchType: "hybrid", Query: "install"},
			wantErr: "hybrid search needs both query and keywords",
		},
		{
			name:    "hybrid search needs a query",
			args:    searchChunksArgs{PipelineName: "docs", SearchType: "hybrid", Keywords: terms("helm")},
			wantErr: "hybrid search needs both query and keywords",
		},
		{
			name: "hybrid search cannot be paged",
			args: searchChunksArgs{
				PipelineName: "docs", SearchType: "hybrid", Query: "install", Keywords: terms("helm"), Offset: 10,
			},
			wantErr: "hybrid search cannot be paged; use keyword search with offset to see every keyword match",
		},
		{
			name:    "a negative offset is refused",
			args:    searchChunksArgs{PipelineName: "docs", Query: "install", Offset: -1},
			wantErr: "offset must not be negative, got -1",
		},
		{
			name:    "an entry with neither term nor regex is refused",
			args:    searchChunksArgs{PipelineName: "docs", SearchType: "keyword", Keywords: terms("helm", "  ")},
			wantErr: "keywords entry 1 needs a term, a regex, or both",
		},
		{
			name: "an overlong term is refused",
			args: searchChunksArgs{
				PipelineName: "docs", SearchType: "keyword", Keywords: terms(strings.Repeat("a", maxKeywordLength+1)),
			},
			wantErr: "keywords entry 0: term must be at most 100 characters",
		},
		{
			name: "too many raw entries are refused before any is validated",
			args: searchChunksArgs{PipelineName: "docs", SearchType: "keyword", Keywords: func() []keywordArg {
				copies := make([]keywordArg, maxRawKeywords+1)
				for i := range copies {
					copies[i] = keywordArg{Regex: `(.{1,1000}){20}`}
				}
				return copies
			}()},
			wantErr: "at most 40 keywords entries may be sent, got 41",
		},
		{
			name:    "too many distinct entries are refused",
			args:    searchChunksArgs{PipelineName: "docs", SearchType: "keyword", Keywords: tooManyKeywords},
			wantErr: "at most 20 distinct keywords entries are allowed, got 21",
		},
		{
			name: "an overlong regex is refused",
			args: searchChunksArgs{PipelineName: "docs", SearchType: "keyword", Keywords: []keywordArg{
				{Regex: strings.Repeat("a", maxRegexLength+1)},
			}},
			wantErr: "keywords entry 0: regex must be at most 256 characters",
		},
		{
			name: "a backreference is refused before it reaches the warehouse",
			args: searchChunksArgs{PipelineName: "docs", SearchType: "keyword", Keywords: []keywordArg{
				{Term: "a"}, {Term: "aa", Regex: `(a+)\1`},
			}},
			wantErr: "keywords entry 1: regex is not valid: error parsing regexp: invalid escape sequence: `\\1`",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseSearchRequest(tt.args)
			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

// fakeSearcher records each search and answers from canned results. Hybrid
// calls it from two goroutines, hence the mutex.
type fakeSearcher struct {
	mu sync.Mutex

	vectorChunks  []snowflake.ChunkResult
	vectorErr     error
	keywordResult snowflake.KeywordSearchResult
	keywordErr    error
	// keywordCalled is closed on the first keyword search, when set.
	keywordCalled chan struct{}

	gotVector   []snowflake.VectorSearch
	gotKeywords []snowflake.KeywordSearch
}

func (f *fakeSearcher) searchByVector(_ context.Context, search snowflake.VectorSearch) ([]snowflake.ChunkResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gotVector = append(f.gotVector, search)
	return f.vectorChunks, f.vectorErr
}

func (f *fakeSearcher) searchByKeywords(_ context.Context, search snowflake.KeywordSearch) (snowflake.KeywordSearchResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gotKeywords = append(f.gotKeywords, search)
	if f.keywordCalled != nil && len(f.gotKeywords) == 1 {
		close(f.keywordCalled)
	}
	return f.keywordResult, f.keywordErr
}

type fakeEmbedder struct {
	vector string
	err    error
	// waitFor, when set, blocks the embedding until it closes or a second passes.
	waitFor <-chan struct{}

	gotQuery string
}

func (f *fakeEmbedder) embedQuery(_ context.Context, query string) (string, error) {
	f.gotQuery = query
	if f.waitFor != nil {
		select {
		case <-f.waitFor:
		case <-time.After(time.Second):
			return "", errors.New("keyword search did not start while the embedding was in flight")
		}
	}
	return f.vector, f.err
}

var testTables = searchTables{
	embeddings:    snowflake.Table{Database: "DOCS_DB", Schema: "MARTS", Name: "EMBEDDINGS_MV"},
	keyword:       snowflake.Table{Database: "DOCS_DB", Schema: "MARTS", Name: "CHUNKS_MV"},
	keywordSource: snowflake.ChunkSourceChunks,
}

func chunksWithIDs(ids ...string) []snowflake.ChunkResult {
	chunks := make([]snowflake.ChunkResult, len(ids))
	for i, id := range ids {
		chunks[i] = snowflake.ChunkResult{ChunkID: id, FileID: strings.Split(id, "#")[0]}
	}
	return chunks
}

func chunkIDs(chunks []snowflake.ChunkResult) []string {
	ids := make([]string, len(chunks))
	for i, chunk := range chunks {
		ids[i] = chunk.ChunkID
	}
	return ids
}

func intPointer(value int) *int           { return &value }
func floatPointer(value float64) *float64 { return &value }
func boolPointer(value bool) *bool        { return &value }

func TestRunSemanticSearch(t *testing.T) {
	request := searchRequest{
		searchType: searchTypeSemantic, query: "install", filePattern: "docs/%", minScore: floatPointer(0.7),
		limit: 2, offset: 4,
	}

	tests := []struct {
		name           string
		searcher       *fakeSearcher
		embedder       *fakeEmbedder
		wantIDs        []string
		wantHasMore    *bool
		wantNextOffset *int
		wantErr        error
	}{
		{
			name:           "the probe row means there is another page",
			searcher:       &fakeSearcher{vectorChunks: chunksWithIDs("a#0", "a#1", "b#0")},
			embedder:       &fakeEmbedder{vector: "[0.1]"},
			wantIDs:        []string{"a#0", "a#1"},
			wantHasMore:    boolPointer(true),
			wantNextOffset: intPointer(6),
		},
		{
			name:        "a short page is the last one",
			searcher:    &fakeSearcher{vectorChunks: chunksWithIDs("a#0")},
			embedder:    &fakeEmbedder{vector: "[0.1]"},
			wantIDs:     []string{"a#0"},
			wantHasMore: boolPointer(false),
		},
		{
			name:        "no matches is an empty list, not null",
			searcher:    &fakeSearcher{},
			embedder:    &fakeEmbedder{vector: "[0.1]"},
			wantIDs:     []string{},
			wantHasMore: boolPointer(false),
		},
		{
			name:     "an embedding failure is reported as one",
			searcher: &fakeSearcher{},
			embedder: &fakeEmbedder{err: errors.New("endpoint down")},
			wantErr:  errQueryEmbedding,
		},
		{
			name:     "a warehouse failure is a semantic search failure",
			searcher: &fakeSearcher{vectorErr: errors.New("warehouse suspended")},
			embedder: &fakeEmbedder{vector: "[0.1]"},
			wantErr:  errSemanticSearch,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			response, err := runChunkSearch(testContext(), request, testTables, tt.searcher, tt.embedder)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, "install", tt.embedder.gotQuery)
			require.Len(t, tt.searcher.gotVector, 1)
			assert.Equal(t, snowflake.VectorSearch{
				Table: testTables.embeddings, VectorLiteral: "[0.1]", FilePattern: "docs/%",
				MinScore: floatPointer(0.7), Limit: 3, Offset: 4,
			}, tt.searcher.gotVector[0])
			assert.Empty(t, tt.searcher.gotKeywords)

			assert.Equal(t, searchTypeSemantic, response.SearchType)
			assert.Equal(t, tt.wantIDs, chunkIDs(response.Chunks))
			assert.Equal(t, tt.wantHasMore, response.HasMore)
			assert.Equal(t, tt.wantNextOffset, response.NextOffset)
			assert.Nil(t, response.TotalMatches)
		})
	}
}

func TestRunKeywordSearch(t *testing.T) {
	keywords := []snowflake.KeywordTerm{{Term: "ERR_4031"}, {Term: "code", Regex: `\d+`}}
	request := searchRequest{searchType: searchTypeKeyword, keywords: keywords, filePattern: "2024-%", limit: 2, offset: 2}

	t.Run("pages through every match with the total", func(t *testing.T) {
		searcher := &fakeSearcher{keywordResult: snowflake.KeywordSearchResult{
			Chunks: chunksWithIDs("a#0", "a#1", "b#0"), TotalMatches: 9,
		}}
		embedder := &fakeEmbedder{}

		response, err := runChunkSearch(testContext(), request, testTables, searcher, embedder)
		require.NoError(t, err)

		require.Len(t, searcher.gotKeywords, 1)
		assert.Equal(t, snowflake.KeywordSearch{
			Table: testTables.keyword, Source: snowflake.ChunkSourceChunks, Terms: keywords,
			FilePattern: "2024-%", Limit: 3, Offset: 2,
		}, searcher.gotKeywords[0])
		assert.Empty(t, searcher.gotVector)
		assert.Empty(t, embedder.gotQuery, "keyword search must not call the embedding endpoint")

		assert.Equal(t, []string{"a#0", "a#1"}, chunkIDs(response.Chunks))
		assert.Equal(t, intPointer(9), response.TotalMatches)
		assert.Equal(t, boolPointer(true), response.HasMore)
		assert.Equal(t, intPointer(4), response.NextOffset)
	})

	t.Run("a page past the last match reports no total, with a note", func(t *testing.T) {
		searcher := &fakeSearcher{}

		response, err := runChunkSearch(testContext(), request, testTables, searcher, &fakeEmbedder{})
		require.NoError(t, err)

		assert.Empty(t, response.Chunks)
		assert.Nil(t, response.TotalMatches, "zero would read as nothing matched")
		assert.Equal(t, boolPointer(false), response.HasMore)
		assert.Equal(t, []string{
			"offset 2 is past the last match, so this page is empty and the total is unknown here. Search again from offset 0 for the total.",
		}, response.Notes)
	})

	t.Run("an empty first page really is zero matches", func(t *testing.T) {
		firstPage := request
		firstPage.offset = 0

		response, err := runChunkSearch(testContext(), firstPage, testTables, &fakeSearcher{}, &fakeEmbedder{})
		require.NoError(t, err)

		assert.Equal(t, intPointer(0), response.TotalMatches)
		assert.Empty(t, response.Notes)
	})

	t.Run("a warehouse failure is a keyword search failure", func(t *testing.T) {
		searcher := &fakeSearcher{keywordErr: errors.New("statement aborted")}

		_, err := runChunkSearch(testContext(), request, testTables, searcher, &fakeEmbedder{})
		require.ErrorIs(t, err, errKeywordSearch)
	})
}

func TestRunHybridSearch(t *testing.T) {
	request := searchRequest{
		searchType: searchTypeHybrid, query: "outage", keywords: []snowflake.KeywordTerm{{Term: "INC-1"}},
		filePattern: "docs/%", limit: 3,
	}
	wantVector := snowflake.VectorSearch{
		Table: testTables.embeddings, VectorLiteral: "[0.1]", FilePattern: "docs/%", Limit: 3,
	}
	wantKeyword := snowflake.KeywordSearch{
		Table: testTables.keyword, Source: snowflake.ChunkSourceChunks,
		Terms: []snowflake.KeywordTerm{{Term: "INC-1"}}, FilePattern: "docs/%", Limit: 3,
	}

	tests := []struct {
		name      string
		searcher  *fakeSearcher
		embedder  *fakeEmbedder
		wantIDs   []string
		wantNotes []string
		wantErrs  []error
	}{
		{
			name: "both legs are merged without duplicates",
			searcher: &fakeSearcher{
				vectorChunks:  chunksWithIDs("a#0", "b#0"),
				keywordResult: snowflake.KeywordSearchResult{Chunks: chunksWithIDs("b#0", "c#0")},
			},
			embedder: &fakeEmbedder{vector: "[0.1]"},
			wantIDs:  []string{"b#0", "a#0", "c#0"},
		},
		{
			name: "a failed semantic leg returns keyword results with a note",
			searcher: &fakeSearcher{
				keywordResult: snowflake.KeywordSearchResult{Chunks: chunksWithIDs("c#0")},
			},
			embedder:  &fakeEmbedder{err: errors.New("endpoint down")},
			wantIDs:   []string{"c#0"},
			wantNotes: []string{"Semantic search failed, so these results come from keyword search alone."},
		},
		{
			name: "a failed keyword leg returns semantic results with a note",
			searcher: &fakeSearcher{
				vectorChunks: chunksWithIDs("a#0"),
				keywordErr:   errors.New("statement aborted"),
			},
			embedder:  &fakeEmbedder{vector: "[0.1]"},
			wantIDs:   []string{"a#0"},
			wantNotes: []string{"Keyword search failed, so these results come from semantic search alone."},
		},
		{
			name:     "both legs failing is an error naming both",
			searcher: &fakeSearcher{vectorErr: errors.New("suspended"), keywordErr: errors.New("aborted")},
			embedder: &fakeEmbedder{vector: "[0.1]"},
			wantErrs: []error{errSemanticSearch, errKeywordSearch},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			response, err := runChunkSearch(testContext(), request, testTables, tt.searcher, tt.embedder)
			if tt.wantErrs != nil {
				for _, wantErr := range tt.wantErrs {
					require.ErrorIs(t, err, wantErr)
				}
				return
			}
			require.NoError(t, err)
			assert.Equal(t, searchTypeHybrid, response.SearchType)
			assert.Equal(t, tt.wantIDs, chunkIDs(response.Chunks))
			assert.Equal(t, tt.wantNotes, response.Notes)
			assert.Nil(t, response.HasMore, "hybrid is not paged")
			assert.Nil(t, response.NextOffset)
			assert.Nil(t, response.TotalMatches)

			// Each leg fetches the page size from the first row, with no probe row.
			assert.Equal(t, []snowflake.KeywordSearch{wantKeyword}, tt.searcher.gotKeywords)
			if tt.embedder.err == nil {
				assert.Equal(t, []snowflake.VectorSearch{wantVector}, tt.searcher.gotVector)
			} else {
				assert.Empty(t, tt.searcher.gotVector, "no vector query runs without an embedding")
			}
		})
	}
}

// The keyword query must not wait for the embedding call. The embedder blocks
// until the keyword search has started, so a sequential implementation fails.
func TestRunHybridSearchStartsBothLegsAtOnce(t *testing.T) {
	keywordCalled := make(chan struct{})
	searcher := &fakeSearcher{
		vectorChunks:  chunksWithIDs("a#0"),
		keywordResult: snowflake.KeywordSearchResult{Chunks: chunksWithIDs("b#0")},
		keywordCalled: keywordCalled,
	}
	embedder := &fakeEmbedder{vector: "[0.1]", waitFor: keywordCalled}
	request := searchRequest{searchType: searchTypeHybrid, query: "outage", keywords: []snowflake.KeywordTerm{{Term: "INC-1"}}, limit: 5}

	response, err := runChunkSearch(testContext(), request, testTables, searcher, embedder)
	require.NoError(t, err)
	assert.Empty(t, response.Notes)
	assert.Equal(t, []string{"a#0", "b#0"}, chunkIDs(response.Chunks))
}

func TestMergeHybrid(t *testing.T) {
	t.Run("chunks found by both come first, then the legs alternate", func(t *testing.T) {
		semanticChunks := chunksWithIDs("s1#0", "both1#0", "s2#0", "both2#0", "s3#0")
		semanticChunks[1].Score = "0.91"
		keywordChunks := chunksWithIDs("both2#0", "k1#0", "both1#0")
		keywordChunks[2].KeywordMatches = "2"

		merged := mergeHybrid(semanticChunks, keywordChunks, 10)

		assert.Equal(t, []string{"both1#0", "both2#0", "s1#0", "k1#0", "s2#0", "s3#0"}, chunkIDs(merged))
		assert.Equal(t, "0.91", merged[0].Score, "a chunk found by both keeps its cosine score")
		assert.Equal(t, "2", merged[0].KeywordMatches, "and gains its keyword match count")
		assert.Equal(t, []string{searchTypeSemantic, searchTypeKeyword}, merged[0].MatchedBy)
		assert.Equal(t, []string{searchTypeSemantic}, merged[2].MatchedBy)
		assert.Equal(t, []string{searchTypeKeyword}, merged[3].MatchedBy)
	})

	t.Run("the merged list is cut to the limit", func(t *testing.T) {
		merged := mergeHybrid(chunksWithIDs("a#0", "b#0"), chunksWithIDs("c#0", "d#0"), 3)
		assert.Equal(t, []string{"a#0", "c#0", "b#0"}, chunkIDs(merged))
	})

	t.Run("repeats within one leg are dropped", func(t *testing.T) {
		merged := mergeHybrid(chunksWithIDs("a#0", "a#0"), chunksWithIDs("b#0", "b#0"), 10)
		assert.Equal(t, []string{"a#0", "b#0"}, chunkIDs(merged))
	})

	t.Run("rows without a chunk ID match on file and position", func(t *testing.T) {
		semanticChunks := []snowflake.ChunkResult{{FileID: "old", ChunkIndex: "3"}}
		keywordChunks := []snowflake.ChunkResult{{FileID: "old", ChunkIndex: "3", KeywordMatches: "1"}}

		merged := mergeHybrid(semanticChunks, keywordChunks, 10)
		require.Len(t, merged, 1)
		assert.Equal(t, []string{searchTypeSemantic, searchTypeKeyword}, merged[0].MatchedBy)
	})

	t.Run("the SQL's chunk key decides identity, so a legacy row matches its keyword hit", func(t *testing.T) {
		semanticChunks := []snowflake.ChunkResult{{FileID: "install", ChunkIndex: "3", ChunkKey: "docs/install.md#3"}}
		keywordChunks := []snowflake.ChunkResult{
			{FileID: "install", ChunkIndex: "3", ChunkID: "docs/install.md#3", ChunkKey: "docs/install.md#3"},
			{FileID: "install", ChunkIndex: "3", ChunkID: "guides/install.md#3", ChunkKey: "guides/install.md#3"},
		}

		merged := mergeHybrid(semanticChunks, keywordChunks, 10)

		require.Len(t, merged, 2, "files sharing a stem stay distinct")
		assert.Equal(t, []string{searchTypeSemantic, searchTypeKeyword}, merged[0].MatchedBy)
		assert.Equal(t, "guides/install.md#3", merged[1].ChunkKey)
	})

	t.Run("both legs empty is an empty list", func(t *testing.T) {
		assert.Empty(t, mergeHybrid(nil, nil, 10))
	})
}

func TestSearchErrorMessage(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{
			name: "a timeout suggests narrowing the search",
			err:  fmt.Errorf("%w: %w", errKeywordSearch, context.DeadlineExceeded),
			want: "Error: the search took longer than 30s and was stopped. Narrow it with file_path_filter, more specific terms or simpler regexes.",
		},
		{
			name: "an embedding timeout is an embedding failure, not a slow query",
			err:  fmt.Errorf("%w: %w", errQueryEmbedding, &url.Error{Op: "Post", URL: "http://embed", Err: context.DeadlineExceeded}),
			want: "Error: the query could not be embedded for semantic search. This is not the same as no matches, so it is worth retrying.",
		},
		{
			name: "a table the caller cannot read is permanent",
			err:  fmt.Errorf("%w: query failed: %w", errKeywordSearch, &gosnowflake.SnowflakeError{Number: 2003, SQLState: "42S02"}),
			want: "Error: this pipeline's search tables do not exist or you are not authorized to read them. Retrying will not help.",
		},
		{
			name: "any other rejection by Snowflake is permanent",
			err:  fmt.Errorf("%w: query failed: %w", errKeywordSearch, &gosnowflake.SnowflakeError{Number: 1003, SQLState: "42000"}),
			want: "Error: Snowflake rejected the search (error 1003). Retrying the same search will not help.",
		},
		{
			name: "an embedding failure says so",
			err:  fmt.Errorf("%w: %w", errQueryEmbedding, errors.New("connection refused")),
			want: "Error: the query could not be embedded for semantic search. This is not the same as no matches, so it is worth retrying.",
		},
		{
			name: "two failed legs read as a failed search",
			err: errors.Join(fmt.Errorf("%w: down", errQueryEmbedding),
				fmt.Errorf("%w: aborted", errKeywordSearch)),
			want: "Error: the search failed. This is not the same as no matches, so it is worth retrying.",
		},
		{
			name: "the underlying error is never repeated",
			err:  fmt.Errorf("%w: connection reset: table DOCS_DB.MARTS.CHUNKS_MV", errKeywordSearch),
			want: "Error: the search failed. This is not the same as no matches, so it is worth retrying.",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, searchErrorMessage(tt.err))
		})
	}
}

func TestRedactSearchTerms(t *testing.T) {
	tests := []struct {
		name    string
		request searchRequest
		message string
		want    string
	}{
		{
			name: "every term is removed",
			request: searchRequest{query: "salary of Jane", keywords: []snowflake.KeywordTerm{
				{Term: "4111111111111111"}, {Regex: `AKIA[0-9A-Z]{16}`},
			}},
			message: "Invalid regular expression: 'AKIA[0-9A-Z]{16}' near 4111111111111111 for salary of Jane",
			want:    "Invalid regular expression: '[redacted]' near [redacted] for [redacted]",
		},
		{
			name: "a term inside a longer one does not leave the rest behind",
			request: searchRequest{keywords: []snowflake.KeywordTerm{
				{Term: "password", Regex: `(password|passwd)\s*[:=]\s*hunter2`},
			}},
			message: `bad pattern '(password|passwd)\s*[:=]\s*hunter2'`,
			want:    "bad pattern '[redacted]'",
		},
		{
			name:    "a JSON-escaped echo is removed too",
			request: searchRequest{query: `say "hello" \ there`},
			message: `embedding API error: {"input":"say \"hello\" \\ there"}`,
			want:    `embedding API error: {"input":"[redacted]"}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, redactSearchTerms(tt.message, tt.request))
		})
	}
}

func TestSearchErrorLogFields(t *testing.T) {
	request := searchRequest{keywords: []snowflake.KeywordTerm{{Regex: "AKIA[0-9A-Z]{16}"}}}

	t.Run("a Snowflake error is logged by code, never by message", func(t *testing.T) {
		err := fmt.Errorf("%w: query failed: %w", errKeywordSearch, &gosnowflake.SnowflakeError{
			Number: 100048, SQLState: "2201B", QueryID: "01b2-query",
			Message: "Invalid regular expression: 'aKiA[0-9a-z]{16}'",
		})

		fields := searchErrorLogFields(err, request)

		assert.Equal(t, []any{"snowflake_error_code", 100048, "sql_state", "2201B", "query_id", "01b2-query"}, fields)
		assert.NotContains(t, fmt.Sprint(fields...), "aKiA", "a differently cased echo must not reach the log")
	})

	t.Run("any other error is logged redacted", func(t *testing.T) {
		err := fmt.Errorf("%w: echo AKIA[0-9A-Z]{16}", errQueryEmbedding)

		fields := searchErrorLogFields(err, request)

		assert.Equal(t, []any{"error", "generating query embedding: echo [redacted]"}, fields)
	})
}

func TestValidateRegex(t *testing.T) {
	tests := []struct {
		name    string
		pattern string
		wantErr string
	}{
		{name: "an empty pattern is no regex", pattern: ""},
		{name: "Perl class escapes Snowflake supports", pattern: `ERR-\d{4}\s\w+`},
		{name: "word boundaries", pattern: `\bpassword\b`},
		{name: "POSIX bracket classes", pattern: `(^|[^[:alnum:]])token([^[:alnum:]]|$)`},
		{name: "a plain capturing group with alternation", pattern: `(ERR|WARN)_\d+`},
		{name: "(? inside a bracket class is literal", pattern: `[(?]+`},
		{name: "an escaped ( before ? is literal", pattern: `\(\?`},
		{name: "a ] first in a class is literal", pattern: `[]a]+`},
		{
			name: "a non-capturing group", pattern: `(?:ERR|WARN)_\d+`,
			wantErr: "regex uses a (?...) group or flag, which Snowflake does not support; use a plain (...) group",
		},
		{
			name: "an inline flag", pattern: `(?i)token`,
			wantErr: "regex uses a (?...) group or flag, which Snowflake does not support; use a plain (...) group",
		},
		{
			name: "a named group", pattern: `(?P<code>\d+)`,
			wantErr: "regex uses a (?...) group or flag, which Snowflake does not support; use a plain (...) group",
		},
		{name: "a lazy star", pattern: `a.*?b`, wantErr: "regex uses a lazy quantifier such as *? or +?, which Snowflake does not support"},
		{name: "a lazy plus", pattern: `a+?`, wantErr: "regex uses a lazy quantifier such as *? or +?, which Snowflake does not support"},
		{name: "a lazy question mark", pattern: `ab??`, wantErr: "regex uses a lazy quantifier such as *? or +?, which Snowflake does not support"},
		{name: "a lazy repeat", pattern: `a{2,3}?`, wantErr: "regex uses a lazy quantifier such as *? or +?, which Snowflake does not support"},
		{name: "a Unicode class", pattern: `\p{Greek}`, wantErr: `regex uses \p, which Snowflake does not support`},
		{name: "a Unicode class inside brackets", pattern: `[\pL]`, wantErr: `regex uses \p, which Snowflake does not support`},
		{name: "a text-start anchor", pattern: `\Afoo`, wantErr: `regex uses \A, which Snowflake does not support`},
		{name: "a text-end anchor", pattern: `foo\z`, wantErr: `regex uses \z, which Snowflake does not support`},
		{name: "a literal quote", pattern: `\Qa.b\E`, wantErr: `regex uses \Q, which Snowflake does not support`},
		{
			name: "a backreference", pattern: `(a)\1`,
			wantErr: "regex is not valid: error parsing regexp: invalid escape sequence: `\\1`",
		},
		{name: "an overlong pattern", pattern: strings.Repeat("a", maxRegexLength+1), wantErr: "regex must be at most 256 characters"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateRegex(tt.pattern)
			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestSearchChunksInputSchemaListsTheSearchTypes(t *testing.T) {
	schema, err := searchChunksInputSchema()
	require.NoError(t, err)

	searchType := schema.Properties["search_type"]
	require.NotNil(t, searchType)
	assert.Equal(t, []any{"semantic", "keyword", "hybrid"}, searchType.Enum)
	assert.JSONEq(t, `"semantic"`, string(searchType.Default))

	keywords := schema.Properties["keywords"]
	require.NotNil(t, keywords)
	require.NotNil(t, keywords.MaxItems)
	assert.Equal(t, maxRawKeywords, *keywords.MaxItems)
}

// callSearchChunks drives the registered tool through a real MCP session.
func callSearchChunks(t *testing.T, arguments map[string]any) (*mcp.CallToolResult, error) {
	t.Helper()
	ctx := context.Background()

	server := mcp.NewServer(&mcp.Implementation{Name: "test", Version: "0"}, nil)
	require.NoError(t, RegisterSearchChunks(server, nil, nil))

	serverTransport, clientTransport := mcp.NewInMemoryTransports()
	serverSession, err := server.Connect(ctx, serverTransport, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = serverSession.Close() })

	client := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "0"}, nil)
	clientSession, err := client.Connect(ctx, clientTransport, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = clientSession.Close() })

	return clientSession.CallTool(ctx, &mcp.CallToolParams{Name: "search_chunks", Arguments: arguments})
}

func resultText(t *testing.T, result *mcp.CallToolResult) string {
	t.Helper()
	require.Len(t, result.Content, 1)
	text, ok := result.Content[0].(*mcp.TextContent)
	require.True(t, ok)
	return text.Text
}

func TestSearchChunksTool(t *testing.T) {
	t.Run("invalid arguments are refused before anything else", func(t *testing.T) {
		result, err := callSearchChunks(t, map[string]any{
			"pipeline_name": "docs", "query": "install", "keywords": []map[string]string{{"term": "helm"}},
		})
		require.NoError(t, err)
		assert.True(t, result.IsError)
		assert.Equal(t,
			"Error: keywords apply only to keyword and hybrid search; set search_type accordingly",
			resultText(t, result))
	})

	t.Run("a search_type outside the enum is rejected by the schema", func(t *testing.T) {
		result, err := callSearchChunks(t, map[string]any{
			"pipeline_name": "docs", "query": "install", "search_type": "fuzzy",
		})
		require.NoError(t, err)
		assert.True(t, result.IsError)
		// The handler's own check never says "enum", so this fails if the
		// schema stops carrying it.
		assert.Contains(t, resultText(t, result), "enum")
	})

	t.Run("valid arguments without a caller token stop at authentication", func(t *testing.T) {
		result, err := callSearchChunks(t, map[string]any{
			"pipeline_name": "docs", "search_type": "keyword",
			"keywords": []map[string]string{{"term": "password", "regex": `password\s*[:=]`}},
		})
		require.NoError(t, err)
		assert.True(t, result.IsError)
		assert.Equal(t, errOAuthTokenNotFound, resultText(t, result))
	})
}

// The envelope is the contract a client parses, so its keys are pinned.
func TestSearchChunksResponseShape(t *testing.T) {
	encoded, err := json.Marshal(searchChunksResponse{
		SearchType: searchTypeKeyword, Chunks: []snowflake.ChunkResult{}, TotalMatches: intPointer(0),
		HasMore: boolPointer(false),
	})
	require.NoError(t, err)
	assert.JSONEq(t, `{"search_type":"keyword","chunks":[],"total_matches":0,"has_more":false}`, string(encoded))

	encoded, err = json.Marshal(searchChunksResponse{SearchType: searchTypeHybrid, Chunks: []snowflake.ChunkResult{}})
	require.NoError(t, err)
	assert.JSONEq(t, `{"search_type":"hybrid","chunks":[]}`, string(encoded))
}

type fakeSearchConfigResolver struct {
	configs *k8sclient.SearchQueryConfigs
	err     error
}

func (f fakeSearchConfigResolver) GetPipelineSearchQueryConfigs(
	context.Context, string,
) (*k8sclient.SearchQueryConfigs, error) {
	return f.configs, f.err
}

func TestResolveSearchTables(t *testing.T) {
	embeddings := k8sclient.QueryConfig{Database: "docs-db", Schema: "marts", Table: "embeddings_mv"}
	chunks := &k8sclient.QueryConfig{Database: "docs-db", Schema: "marts", Table: "chunks_mv"}
	embeddingsTable := snowflake.Table{Database: "DOCS_DB", Schema: "MARTS", Name: "EMBEDDINGS_MV"}
	chunksTable := snowflake.Table{Database: "DOCS_DB", Schema: "MARTS", Name: "CHUNKS_MV"}

	tests := []struct {
		name         string
		resolver     fakeSearchConfigResolver
		needsKeyword bool
		want         searchTables
		wantNotes    []string
		wantErr      string
		wantErrIs    error
	}{
		{
			name:         "keyword search reads the chunks table, names normalized",
			resolver:     fakeSearchConfigResolver{configs: &k8sclient.SearchQueryConfigs{Embeddings: embeddings, Chunks: chunks}},
			needsKeyword: true,
			want:         searchTables{embeddings: embeddingsTable, keyword: chunksTable, keywordSource: snowflake.ChunkSourceChunks},
		},
		{
			name:         "without a chunks table keyword search falls back with a note",
			resolver:     fakeSearchConfigResolver{configs: &k8sclient.SearchQueryConfigs{Embeddings: embeddings}},
			needsKeyword: true,
			want: searchTables{
				embeddings: embeddingsTable, keyword: embeddingsTable, keywordSource: snowflake.ChunkSourceEmbeddings,
			},
			wantNotes: []string{keywordFallbackNote},
		},
		{
			name:     "semantic search needs no keyword table and gets no note",
			resolver: fakeSearchConfigResolver{configs: &k8sclient.SearchQueryConfigs{Embeddings: embeddings}},
			want:     searchTables{embeddings: embeddingsTable},
		},
		{
			name:         "a lookup failure is returned, never a fallback",
			resolver:     fakeSearchConfigResolver{err: k8sclient.ErrPipelineNotFound},
			needsKeyword: true,
			wantErrIs:    k8sclient.ErrPipelineNotFound,
		},
		{
			name: "an incomplete embeddings config is refused",
			resolver: fakeSearchConfigResolver{configs: &k8sclient.SearchQueryConfigs{
				Embeddings: k8sclient.QueryConfig{Database: "docs-db", Table: "embeddings_mv"},
			}},
			wantErr: `incomplete query config: database "docs-db", schema "", table "embeddings_mv"`,
		},
		{
			name: "an incomplete chunks config is refused",
			resolver: fakeSearchConfigResolver{configs: &k8sclient.SearchQueryConfigs{
				Embeddings: embeddings, Chunks: &k8sclient.QueryConfig{Schema: "marts"},
			}},
			needsKeyword: true,
			wantErr:      `incomplete query config: database "", schema "marts", table ""`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, notes, err := resolveSearchTables(context.Background(), tt.resolver, "docs", tt.needsKeyword)
			switch {
			case tt.wantErrIs != nil:
				require.ErrorIs(t, err, tt.wantErrIs)
			case tt.wantErr != "":
				require.EqualError(t, err, tt.wantErr)
			default:
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
				assert.Equal(t, tt.wantNotes, notes)
			}
		})
	}
}

func TestResolveErrorMessage(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{
			name: "a missing pipeline points at the name",
			err:  fmt.Errorf("%w: %q", k8sclient.ErrPipelineNotFound, "dcos"),
			want: `Error: there is no pipeline named "dcos". Please verify the pipeline name is correct.`,
		},
		{
			name: "a pipeline without an embeddings table cannot be searched",
			err:  fmt.Errorf("pipeline %q has %w", "dcos", k8sclient.ErrNoQueryConfig),
			want: `Error: pipeline "dcos" has no embeddings table configured, so it cannot be searched.`,
		},
		{
			name: "anything else is for an administrator",
			err:  errors.New("connection refused"),
			want: `Error: pipeline "dcos" cannot be searched. Ask an administrator to check its configuration.`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, resolveErrorMessage(tt.err, "dcos"))
		})
	}
}

func TestLogRoundTrip(t *testing.T) {
	tests := []struct {
		name        string
		result      *mcp.CallToolResult
		wantIsError bool
	}{
		{name: "a successful call", result: &mcp.CallToolResult{}, wantIsError: false},
		{name: "a call that returned an error result", result: &mcp.CallToolResult{IsError: true}, wantIsError: true},
		{name: "a call that never produced a result", result: nil, wantIsError: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var output bytes.Buffer
			log := slog.New(slog.NewJSONHandler(&output, nil))

			logRoundTrip(log, time.Now().Add(-150*time.Millisecond), tt.result)

			var entry map[string]any
			require.NoError(t, json.Unmarshal(output.Bytes(), &entry))
			assert.Equal(t, "tool finished", entry["msg"])
			assert.Equal(t, tt.wantIsError, entry["is_error"])
			durationMS, ok := entry["duration_ms"].(float64)
			require.True(t, ok, "duration_ms must be a number")
			assert.GreaterOrEqual(t, durationMS, float64(150))
		})
	}
}

// The round trip is logged on early exits too, not only after a search.
func TestSearchChunksToolLogsRoundTripOnEarlyExit(t *testing.T) {
	var output bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	result, err := callSearchChunks(t, map[string]any{
		"pipeline_name": "docs", "query": "install", "keywords": []map[string]string{{"term": "helm"}},
	})
	require.NoError(t, err)
	require.True(t, result.IsError)

	assert.Contains(t, output.String(), `"msg":"tool finished"`)
	assert.Contains(t, output.String(), `"duration_ms":`)
}
