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
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// Table is a fully qualified Snowflake table or view. Its parts come from
// pipeline configuration and are interpolated into SQL, so they must never
// carry caller input.
type Table struct {
	Database string
	Schema   string
	Name     string
}

func (t Table) qualified() string {
	return t.Database + "." + t.Schema + "." + t.Name
}

// ChunkSource names the view a keyword search reads, which decides where a
// row's chunk ID comes from.
type ChunkSource int

const (
	// ChunkSourceChunks is the chunks view. It holds every chunk, including
	// ones never embedded, but stores no chunk ID.
	ChunkSourceChunks ChunkSource = iota
	// ChunkSourceEmbeddings is the embeddings view, which stores the chunk ID.
	ChunkSourceEmbeddings
)

// chunkIDExpression yields a row's chunk ID. The chunks view rebuilds it from
// the two halves the embeddings stage stores it from, see unstructured.ChunkID.
func (s ChunkSource) chunkIDExpression() string {
	if s == ChunkSourceChunks {
		return "FILE_PATH || '#' || CHUNK_INDEX"
	}
	return "CHUNK_ID"
}

// VectorSearch is one page of a cosine similarity search.
type VectorSearch struct {
	Table         Table
	VectorLiteral string
	// FilePattern is a SQL LIKE pattern on FILE_ID, escaped with a backslash.
	// Empty searches every file.
	FilePattern string
	// MinScore, when set, drops chunks whose cosine similarity is below it.
	MinScore *float64
	Limit    int
	Offset   int
}

// KeywordTerm is one thing to look for. A chunk matches it when the chunk
// contains Term as a case-insensitive substring or Regex occurs in it; either
// may be empty, but not both.
type KeywordTerm struct {
	Term  string
	Regex string
	// WholeWord requires Term to stand alone: bounded by the start or end of a
	// line, or by a character that is not a letter, digit or underscore.
	WholeWord bool
	// CaseSensitive matches Term and Regex with case as given.
	CaseSensitive bool
}

// KeywordSearch is one page of a literal and pattern search. A chunk matches
// if it matches any of Terms.
type KeywordSearch struct {
	Table  Table
	Source ChunkSource
	Terms  []KeywordTerm
	// FilePattern is a SQL LIKE pattern on FILE_ID, escaped with a backslash.
	FilePattern string
	Limit       int
	Offset      int
}

// KeywordSearchResult is one page of keyword matches and the number of
// matching chunks across all pages.
type KeywordSearchResult struct {
	Chunks       []ChunkResult
	TotalMatches int
}

// SearchChunksByVector returns one page of chunks ranked by cosine similarity,
// best first, with duplicate rows of a chunk collapsed so pages do not shift.
func SearchChunksByVector(ctx context.Context, oauthToken string, search VectorSearch) ([]ChunkResult, error) {
	query, args, err := buildVectorSearchQuery(search)
	if err != nil {
		return nil, err
	}
	chunks, err := queryRows[ChunkResult](ctx, oauthToken, query, args...)
	if err != nil {
		return nil, err
	}
	return promoteVariants(chunks), nil
}

// SearchChunksByKeywords returns one page of chunks matching any of the terms,
// ranked by how many terms each matches and then by how often. Every
// caller-supplied value is bound, never interpolated.
func SearchChunksByKeywords(ctx context.Context, oauthToken string, search KeywordSearch) (KeywordSearchResult, error) {
	query, args, err := buildKeywordSearchQuery(search)
	if err != nil {
		return KeywordSearchResult{}, err
	}
	chunks, err := queryRows[ChunkResult](ctx, oauthToken, query, args...)
	if err != nil {
		return KeywordSearchResult{}, err
	}
	total, err := totalMatches(chunks)
	if err != nil {
		return KeywordSearchResult{}, err
	}
	return KeywordSearchResult{Chunks: promoteVariants(chunks), TotalMatches: total}, nil
}

// totalMatches reads the window count every row carries. A page past the end
// has no rows, and so no count; it reports zero rather than guessing.
func totalMatches(chunks []ChunkResult) (int, error) {
	if len(chunks) == 0 {
		return 0, nil
	}
	total, err := strconv.Atoi(chunks[0].TotalMatches)
	if err != nil {
		return 0, fmt.Errorf("reading total match count %q: %w", chunks[0].TotalMatches, err)
	}
	return total, nil
}

func validatePage(limit, offset int) error {
	if limit <= 0 {
		return fmt.Errorf("limit must be positive, got %d", limit)
	}
	if offset < 0 {
		return fmt.Errorf("offset must not be negative, got %d", offset)
	}
	return nil
}

// selectColumns renders chunkColumns for a source, substituting the chunk ID
// expression so both views produce the same columns.
func selectColumns(source ChunkSource) string {
	columns := make([]string, len(chunkColumns))
	for i, column := range chunkColumns {
		columns[i] = column
		if column == "CHUNK_ID" && source == ChunkSourceChunks {
			columns[i] = source.chunkIDExpression() + " AS CHUNK_ID"
		}
	}
	return strings.Join(columns, ", ")
}

// chunkKeyExpression identifies a chunk for deduplication. A row written
// before chunk IDs existed has none; its path and position are what its ID
// would have been. FILE_ID is only the last resort, since for some sources it
// is a bare file-name stem that two files can share.
func chunkKeyExpression(source ChunkSource) string {
	if source == ChunkSourceChunks {
		return "COALESCE(" + source.chunkIDExpression() + ", FILE_ID || '#' || CHUNK_INDEX)"
	}
	return "COALESCE(CHUNK_ID, FILE_PATH || '#' || CHUNK_INDEX, FILE_ID || '#' || CHUNK_INDEX)"
}

// chunkByIDQuery selects the chunk whose ID, read or rebuilt per source,
// equals the bound value.
func chunkByIDQuery(table Table, source ChunkSource) string {
	return `SELECT ` + selectColumns(source) + `, 0 AS score FROM ` + table.qualified() +
		` WHERE ` + source.chunkIDExpression() + ` = ? LIMIT 1`
}

// GetChunkByIDInChunksView is GetChunkByID against a chunks view, which also
// holds chunks never embedded but stores no chunk ID, so the ID is rebuilt
// from FILE_PATH and CHUNK_INDEX. Returns nil when the caller cannot see it.
func GetChunkByIDInChunksView(
	ctx context.Context, oauthToken, database, schema, tableName, chunkID string,
) (*ChunkResult, error) {
	table := Table{Database: database, Schema: schema, Name: tableName}
	return queryChunkByID(ctx, oauthToken, table, ChunkSourceChunks, chunkID)
}

func queryChunkByID(
	ctx context.Context, oauthToken string, table Table, source ChunkSource, chunkID string,
) (*ChunkResult, error) {
	chunks, err := queryRows[ChunkResult](ctx, oauthToken, chunkByIDQuery(table, source), chunkID)
	if err != nil {
		return nil, err
	}
	if len(chunks) == 0 {
		return nil, nil
	}
	return &promoteVariants(chunks)[0], nil
}

func buildVectorSearchQuery(search VectorSearch) (string, []any, error) {
	if err := validatePage(search.Limit, search.Offset); err != nil {
		return "", nil, err
	}
	if search.VectorLiteral == "" {
		return "", nil, errors.New("vector literal is empty")
	}
	if search.MinScore != nil && (*search.MinScore < -1 || *search.MinScore > 1) {
		return "", nil, fmt.Errorf("min score must be between -1 and 1, got %v", *search.MinScore)
	}

	var args []any
	// A row with no embedding has a NULL score, which DESC ordering would put
	// first.
	where := "EMBEDDING IS NOT NULL"
	if search.FilePattern != "" {
		where += ` AND FILE_ID LIKE ? ESCAPE '\\'`
		args = append(args, search.FilePattern)
	}
	threshold := ""
	if search.MinScore != nil {
		threshold = "WHERE SCORE >= ? "
		args = append(args, *search.MinScore)
	}

	query := fmt.Sprintf(
		`WITH candidates AS (`+
			`SELECT %s, %s AS CHUNK_KEY, VECTOR_COSINE_SIMILARITY(EMBEDDING, %s::VECTOR(FLOAT,768)) AS SCORE `+
			`FROM %s WHERE %s) `+
			`SELECT * FROM candidates %s`+
			`QUALIFY ROW_NUMBER() OVER (PARTITION BY CHUNK_KEY ORDER BY SCORE DESC) = 1 `+
			`ORDER BY SCORE DESC, CHUNK_KEY LIMIT %d OFFSET %d`,
		selectColumns(ChunkSourceEmbeddings), chunkKeyExpression(ChunkSourceEmbeddings), search.VectorLiteral,
		search.Table.qualified(), where, threshold, search.Limit, search.Offset,
	)
	return query, args, nil
}

// wholeWordPattern matches term as a literal bounded by non-word characters or
// line ends. Boundaries are spelled out because Snowflake's regex dialect has
// no documented \b; a boundary character is consumed, so two occurrences one
// character apart count once, which affects only ranking.
func wholeWordPattern(term string) string {
	return `(^|[^[:alnum:]_])` + regexp.QuoteMeta(term) + `([^[:alnum:]_]|$)`
}

// buildKeywordSearchQuery computes, per term, a hit count HIT_n: substring
// occurrences plus regex occurrences. A term matches when its count is
// nonzero, so each part is evaluated once per row.
func buildKeywordSearchQuery(search KeywordSearch) (string, []any, error) {
	if err := validatePage(search.Limit, search.Offset); err != nil {
		return "", nil, err
	}
	if len(search.Terms) == 0 {
		return "", nil, errors.New("keyword search needs at least one term")
	}

	var args []any
	perTermColumns := make([]string, len(search.Terms))
	matchTerms := make([]string, len(search.Terms))
	hitTerms := make([]string, len(search.Terms))
	for i, term := range search.Terms {
		if term.Term == "" && term.Regex == "" {
			return "", nil, fmt.Errorf("term %d has neither a keyword nor a regex", i)
		}
		caseFlag := "i"
		if term.CaseSensitive {
			caseFlag = "c"
		}
		var counts []string
		switch {
		case term.Term != "" && term.WholeWord:
			counts = append(counts, "REGEXP_COUNT(CHUNK_TEXT, ?, 1, '"+caseFlag+"m')")
			args = append(args, wholeWordPattern(term.Term))
		case term.Term != "" && term.CaseSensitive:
			counts = append(counts, "(LENGTH(CHUNK_TEXT) - LENGTH(REPLACE(CHUNK_TEXT, ?, ''))) / LENGTH(?)")
			args = append(args, term.Term, term.Term)
		case term.Term != "":
			// Occurrences of a substring, from how much shorter the text gets
			// without it; nonzero exactly when the text contains it.
			counts = append(counts, "(LENGTH(LOWER(CHUNK_TEXT)) - "+
				"LENGTH(REPLACE(LOWER(CHUNK_TEXT), LOWER(?), ''))) / LENGTH(LOWER(?))")
			args = append(args, term.Term, term.Term)
		default:
		}
		if term.Regex != "" {
			// REGEXP_LIKE is anchored to the whole chunk; a count asks whether
			// the pattern occurs anywhere in it.
			counts = append(counts, "REGEXP_COUNT(CHUNK_TEXT, ?, 1, '"+caseFlag+"ms')")
			args = append(args, term.Regex)
		}
		hit := fmt.Sprintf("HIT_%d", i)
		perTermColumns[i] = strings.Join(counts, " + ") + " AS " + hit
		matchTerms[i] = "IFF(" + hit + " > 0, 1, 0)"
		hitTerms[i] = hit
	}

	where := "CHUNK_TEXT IS NOT NULL"
	if search.FilePattern != "" {
		where += ` AND FILE_ID LIKE ? ESCAPE '\\'`
		args = append(args, search.FilePattern)
	}

	query := fmt.Sprintf(
		`WITH candidates AS (`+
			`SELECT %s, %s AS CHUNK_KEY, %s FROM %s WHERE %s), `+
			`scored AS (SELECT *, %s AS KEYWORD_MATCHES, %s AS KEYWORD_HITS FROM candidates), `+
			`matched AS (SELECT * FROM scored WHERE KEYWORD_MATCHES > 0 `+
			`QUALIFY ROW_NUMBER() OVER (PARTITION BY CHUNK_KEY ORDER BY KEYWORD_MATCHES DESC, KEYWORD_HITS DESC) = 1) `+
			`SELECT *, COUNT(*) OVER () AS TOTAL_MATCHES FROM matched `+
			`ORDER BY KEYWORD_MATCHES DESC, KEYWORD_HITS DESC, CHUNK_KEY LIMIT %d OFFSET %d`,
		selectColumns(search.Source), chunkKeyExpression(search.Source), strings.Join(perTermColumns, ", "),
		search.Table.qualified(), where,
		strings.Join(matchTerms, " + "), strings.Join(hitTerms, " + "), search.Limit, search.Offset,
	)
	return query, args, nil
}
