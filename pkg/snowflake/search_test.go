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

package snowflake

import (
	"encoding/json"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func floatPointer(value float64) *float64 { return &value }

var testTable = Table{Database: "DOCS_DB", Schema: "MARTS", Name: "EMBEDDINGS_MV"}

// injection is a caller value that would break out of a string literal if it
// were ever interpolated rather than bound.
const injection = "x'); DROP TABLE t; --"

func TestBuildVectorSearchQuery(t *testing.T) {
	tests := []struct {
		name         string
		search       VectorSearch
		wantContains []string
		wantArgs     []any
		wantErr      string
	}{
		{
			name:   "searches every file, skips unembedded rows and collapses duplicates",
			search: VectorSearch{Table: testTable, VectorLiteral: "[0.1,0.2]", Limit: 11, Offset: 20},
			wantContains: []string{
				"FROM DOCS_DB.MARTS.EMBEDDINGS_MV WHERE EMBEDDING IS NOT NULL)",
				"VECTOR_COSINE_SIMILARITY(EMBEDDING, [0.1,0.2]::VECTOR(FLOAT,768)) AS SCORE",
				"COALESCE(CHUNK_ID, FILE_PATH || '#' || CHUNK_INDEX, FILE_ID || '#' || CHUNK_INDEX) AS CHUNK_KEY",
				"QUALIFY ROW_NUMBER() OVER (PARTITION BY CHUNK_KEY ORDER BY SCORE DESC) = 1",
				"ORDER BY SCORE DESC, CHUNK_KEY LIMIT 11 OFFSET 20",
			},
		},
		{
			name: "binds the file pattern",
			search: VectorSearch{
				Table: testTable, VectorLiteral: "[0.1]", FilePattern: injection, Limit: 5,
			},
			wantContains: []string{`WHERE EMBEDDING IS NOT NULL AND FILE_ID LIKE ? ESCAPE '\\'`},
			wantArgs:     []any{injection},
		},
		{
			name: "binds the score threshold after the file pattern",
			search: VectorSearch{
				Table: testTable, VectorLiteral: "[0.1]", FilePattern: "docs/%", MinScore: floatPointer(0.42), Limit: 5,
			},
			wantContains: []string{"SELECT * FROM candidates WHERE SCORE >= ? QUALIFY ROW_NUMBER()"},
			wantArgs:     []any{"docs/%", 0.42},
		},
		{
			name:    "a threshold outside the cosine range is refused",
			search:  VectorSearch{Table: testTable, VectorLiteral: "[0.1]", MinScore: floatPointer(1.5), Limit: 5},
			wantErr: "min score must be between -1 and 1, got 1.5",
		},
		{
			name:    "a zero limit is refused",
			search:  VectorSearch{Table: testTable, VectorLiteral: "[0.1]"},
			wantErr: "limit must be positive, got 0",
		},
		{
			name:    "a negative offset is refused",
			search:  VectorSearch{Table: testTable, VectorLiteral: "[0.1]", Limit: 1, Offset: -1},
			wantErr: "offset must not be negative, got -1",
		},
		{
			name:    "an empty vector is refused",
			search:  VectorSearch{Table: testTable, Limit: 1},
			wantErr: "vector literal is empty",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			query, args, err := buildVectorSearchQuery(tt.search)
			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			for _, fragment := range tt.wantContains {
				assert.Contains(t, query, fragment)
			}
			assert.Equal(t, tt.wantArgs, args)
			assert.Equal(t, strings.Count(query, "?"), len(args), "every placeholder needs exactly one argument")
			assert.NotContains(t, query, injection)
		})
	}
}

func TestBuildKeywordSearchQuery(t *testing.T) {
	chunksTable := Table{Database: "DOCS_DB", Schema: "MARTS", Name: "CHUNKS_MV"}
	const occurrences = "(LENGTH(LOWER(CHUNK_TEXT)) - LENGTH(REPLACE(LOWER(CHUNK_TEXT), LOWER(?), ''))) / LENGTH(LOWER(?))"

	tests := []struct {
		name            string
		search          KeywordSearch
		wantContains    []string
		wantNotContains []string
		wantArgs        []any
		wantErr         string
	}{
		{
			name: "plain terms count substring occurrences and rank by terms matched",
			search: KeywordSearch{
				Table: chunksTable, Source: ChunkSourceChunks,
				Terms: []KeywordTerm{{Term: "alpha"}, {Term: injection}}, Limit: 11,
			},
			wantContains: []string{
				"FILE_PATH || '#' || CHUNK_INDEX AS CHUNK_ID",
				"COALESCE(FILE_PATH || '#' || CHUNK_INDEX, FILE_ID || '#' || CHUNK_INDEX) AS CHUNK_KEY",
				occurrences + " AS HIT_0, " + occurrences + " AS HIT_1",
				"FROM DOCS_DB.MARTS.CHUNKS_MV WHERE CHUNK_TEXT IS NOT NULL)",
				"IFF(HIT_0 > 0, 1, 0) + IFF(HIT_1 > 0, 1, 0) AS KEYWORD_MATCHES",
				"HIT_0 + HIT_1 AS KEYWORD_HITS",
				"WHERE KEYWORD_MATCHES > 0 QUALIFY ROW_NUMBER() OVER (PARTITION BY CHUNK_KEY",
				"COUNT(*) OVER () AS TOTAL_MATCHES",
				"ORDER BY KEYWORD_MATCHES DESC, KEYWORD_HITS DESC, CHUNK_KEY LIMIT 11 OFFSET 0",
			},
			wantNotContains: []string{"REGEXP_COUNT"},
			wantArgs:        []any{"alpha", "alpha", injection, injection},
		},
		{
			name: "a whole word with case kept matches only the exact word",
			search: KeywordSearch{
				Table: chunksTable, Terms: []KeywordTerm{{Term: "ABA", WholeWord: true, CaseSensitive: true}}, Limit: 5,
			},
			wantContains:    []string{"REGEXP_COUNT(CHUNK_TEXT, ?, 1, 'cm') AS HIT_0"},
			wantNotContains: []string{"LOWER("},
			wantArgs:        []any{`(^|[^[:alnum:]_])ABA([^[:alnum:]_]|$)`},
		},
		{
			name:         "a whole word ignoring case uses the case-insensitive flag",
			search:       KeywordSearch{Table: chunksTable, Terms: []KeywordTerm{{Term: "aba", WholeWord: true}}, Limit: 5},
			wantContains: []string{"REGEXP_COUNT(CHUNK_TEXT, ?, 1, 'im') AS HIT_0"},
			wantArgs:     []any{`(^|[^[:alnum:]_])aba([^[:alnum:]_]|$)`},
		},
		{
			name: "a case-sensitive substring compares the text as is",
			search: KeywordSearch{
				Table: chunksTable, Terms: []KeywordTerm{{Term: "ABA", CaseSensitive: true}}, Limit: 5,
			},
			wantContains:    []string{"(LENGTH(CHUNK_TEXT) - LENGTH(REPLACE(CHUNK_TEXT, ?, ''))) / LENGTH(?) AS HIT_0"},
			wantNotContains: []string{"LOWER("},
			wantArgs:        []any{"ABA", "ABA"},
		},
		{
			name: "case_sensitive also keeps case in the entry's regex",
			search: KeywordSearch{
				Table: chunksTable, Terms: []KeywordTerm{{Regex: "ERR-[0-9]+", CaseSensitive: true}}, Limit: 5,
			},
			wantContains: []string{"REGEXP_COUNT(CHUNK_TEXT, ?, 1, 'cms') AS HIT_0"},
			wantArgs:     []any{"ERR-[0-9]+"},
		},
		{
			name: "a term with a regex matches on either, counting both",
			search: KeywordSearch{
				Table: chunksTable, Terms: []KeywordTerm{{Term: "password", Regex: injection}}, Limit: 5,
			},
			wantContains: []string{
				occurrences + " + REGEXP_COUNT(CHUNK_TEXT, ?, 1, 'ims') AS HIT_0",
				"IFF(HIT_0 > 0, 1, 0) AS KEYWORD_MATCHES",
				"HIT_0 AS KEYWORD_HITS",
			},
			wantNotContains: []string{" AND HIT_0", "CONTAINS("},
			wantArgs:        []any{"password", "password", injection},
		},
		{
			name:            "a regex on its own matches wherever it occurs",
			search:          KeywordSearch{Table: chunksTable, Terms: []KeywordTerm{{Regex: `ERR-\d+`}}, Limit: 5},
			wantContains:    []string{"REGEXP_COUNT(CHUNK_TEXT, ?, 1, 'ims') AS HIT_0", "IFF(HIT_0 > 0, 1, 0)"},
			wantNotContains: []string{"LENGTH(LOWER(?))"},
			wantArgs:        []any{`ERR-\d+`},
		},
		{
			name: "mixed terms bind in placeholder order, then the file pattern",
			search: KeywordSearch{
				Table:       chunksTable,
				Terms:       []KeywordTerm{{Term: "alpha"}, {Term: "beta", Regex: "b+"}, {Regex: "c+"}},
				FilePattern: "2024-03-%", Limit: 5, Offset: 10,
			},
			wantContains: []string{
				`WHERE CHUNK_TEXT IS NOT NULL AND FILE_ID LIKE ? ESCAPE '\\')`,
				"IFF(HIT_0 > 0, 1, 0) + IFF(HIT_1 > 0, 1, 0) + IFF(HIT_2 > 0, 1, 0) AS KEYWORD_MATCHES",
				"LIMIT 5 OFFSET 10",
			},
			wantArgs: []any{"alpha", "alpha", "beta", "beta", "b+", "c+", "2024-03-%"},
		},
		{
			name: "the embeddings view reads the stored chunk ID",
			search: KeywordSearch{
				Table: testTable, Source: ChunkSourceEmbeddings, Terms: []KeywordTerm{{Term: "alpha"}}, Limit: 5,
			},
			wantContains: []string{
				"COALESCE(CHUNK_ID, FILE_PATH || '#' || CHUNK_INDEX, FILE_ID || '#' || CHUNK_INDEX) AS CHUNK_KEY",
			},
			wantNotContains: []string{"FILE_PATH || '#' || CHUNK_INDEX AS CHUNK_ID"},
			wantArgs:        []any{"alpha", "alpha"},
		},
		{
			name:    "no terms is refused",
			search:  KeywordSearch{Table: chunksTable, Limit: 5},
			wantErr: "keyword search needs at least one term",
		},
		{
			name:    "a term with neither keyword nor regex is refused",
			search:  KeywordSearch{Table: chunksTable, Terms: []KeywordTerm{{Term: "alpha"}, {}}, Limit: 5},
			wantErr: "term 1 has neither a keyword nor a regex",
		},
		{
			name:    "a zero limit is refused",
			search:  KeywordSearch{Table: chunksTable, Terms: []KeywordTerm{{Term: "alpha"}}},
			wantErr: "limit must be positive, got 0",
		},
		{
			name:    "a negative offset is refused",
			search:  KeywordSearch{Table: chunksTable, Terms: []KeywordTerm{{Term: "alpha"}}, Limit: 1, Offset: -5},
			wantErr: "offset must not be negative, got -5",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			query, args, err := buildKeywordSearchQuery(tt.search)
			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			for _, fragment := range tt.wantContains {
				assert.Contains(t, query, fragment)
			}
			for _, fragment := range tt.wantNotContains {
				assert.NotContains(t, query, fragment)
			}
			assert.Equal(t, tt.wantArgs, args)
			assert.Equal(t, strings.Count(query, "?"), len(args), "every placeholder needs exactly one argument")
			assert.NotContains(t, query, injection)
		})
	}
}

func TestTotalMatches(t *testing.T) {
	tests := []struct {
		name    string
		chunks  []ChunkResult
		want    int
		wantErr string
	}{
		{name: "a page past the end counts zero", chunks: nil, want: 0},
		{name: "reads the first row's count", chunks: []ChunkResult{{TotalMatches: "42"}, {TotalMatches: "42"}}, want: 42},
		{
			name:    "an unreadable count is an error, not zero",
			chunks:  []ChunkResult{{TotalMatches: "many"}},
			wantErr: `reading total match count "many": strconv.Atoi: parsing "many": invalid syntax`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := totalMatches(tt.chunks)
			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

// The total is scanner plumbing and must not be repeated on every chunk.
func TestChunkResultHidesTotalMatches(t *testing.T) {
	encoded, err := json.Marshal(ChunkResult{FileID: "f1", TotalMatches: "7", KeywordMatches: "2"})
	require.NoError(t, err)

	assert.NotContains(t, string(encoded), "total_matches")
	assert.Contains(t, string(encoded), `"keyword_matches":"2"`)
	assert.NotContains(t, string(encoded), `"score"`, "a keyword-only chunk has no cosine score to report")
}

// The lookup behind citations must find a chunk by the same ID searches return,
// whether the view stores it or it has to be rebuilt.
func TestChunkByIDQuery(t *testing.T) {
	tests := []struct {
		name   string
		source ChunkSource
		want   string
	}{
		{
			name:   "the embeddings view matches its stored ID",
			source: ChunkSourceEmbeddings,
			want: "SELECT FILE_ID, CHUNK_INDEX, CHUNK_TEXT, CHUNK_ID, RAW_TEXT, BLOCK_IDS, REGIONS, 0 AS score " +
				"FROM DOCS_DB.MARTS.EMBEDDINGS_MV WHERE CHUNK_ID = ? LIMIT 1",
		},
		{
			name:   "the chunks view matches the rebuilt ID",
			source: ChunkSourceChunks,
			want: "SELECT FILE_ID, CHUNK_INDEX, CHUNK_TEXT, FILE_PATH || '#' || CHUNK_INDEX AS CHUNK_ID, RAW_TEXT, " +
				"BLOCK_IDS, REGIONS, 0 AS score FROM DOCS_DB.MARTS.EMBEDDINGS_MV WHERE FILE_PATH || '#' || CHUNK_INDEX = ? LIMIT 1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, chunkByIDQuery(testTable, tt.source))
		})
	}
}

// A term is a literal, so characters a regex would read as operators must be
// escaped before it is wrapped in word boundaries.
func TestWholeWordPattern(t *testing.T) {
	tests := []struct {
		term string
		want string
	}{
		{term: "ABA", want: `(^|[^[:alnum:]_])ABA([^[:alnum:]_]|$)`},
		{term: "k8s.io", want: `(^|[^[:alnum:]_])k8s\.io([^[:alnum:]_]|$)`},
		{term: "C++ (v2)", want: `(^|[^[:alnum:]_])C\+\+ \(v2\)([^[:alnum:]_]|$)`},
	}

	for _, tt := range tests {
		t.Run(tt.term, func(t *testing.T) {
			pattern := wholeWordPattern(tt.term)
			assert.Equal(t, tt.want, pattern)
			// The pattern must find the literal term and not the term inside a longer word.
			compiled := regexp.MustCompile(pattern)
			assert.True(t, compiled.MatchString("see "+tt.term+" here"))
			assert.False(t, compiled.MatchString("x"+tt.term+"y"))
		})
	}
}
