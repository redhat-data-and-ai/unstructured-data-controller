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
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/snowflakedb/gosnowflake"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/logger"
)

const maxQueryRetries = 3

// openConnectionIn opens a connection with the session's database and schema
// set, which a row access policy comparing CURRENT_SCHEMA() needs in order to
// match. Empty values leave the session unqualified, as before.
func openConnectionIn(oauthToken, database, schema string) (*sql.DB, error) {
	cfg, err := connectionConfig(oauthToken, database, schema)
	if err != nil {
		return nil, err
	}

	dsn, err := gosnowflake.DSN(cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to build snowflake DSN: %w", err)
	}

	db, err := sql.Open("snowflake", dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to create snowflake connection: %w", err)
	}

	return db, nil
}

// connectionConfig builds the driver config for a caller's connection.
func connectionConfig(oauthToken, database, schema string) (*gosnowflake.Config, error) {
	account := os.Getenv("SNOWFLAKE_ACCOUNT")
	if account == "" {
		return nil, errors.New("SNOWFLAKE_ACCOUNT environment variable not set")
	}

	warehouse := os.Getenv("SNOWFLAKE_WAREHOUSE")
	if warehouse == "" {
		warehouse = "DEFAULT"
	}

	cfg := &gosnowflake.Config{
		Account:       account,
		Authenticator: gosnowflake.AuthTypeOAuth,
		Token:         oauthToken,
		Role:          "PUBLIC",
		Warehouse:     warehouse,
		Database:      database,
		Schema:        schema,
		OCSPFailOpen:  gosnowflake.OCSPFailOpenTrue,
		// The driver logs failed queries with the server's message, which can
		// quote a caller's bound search terms; callers log errors themselves.
		// Deprecated, but v1.19 has no replacement until its logging rework.
		Tracing: "OFF",
	}
	return cfg, nil
}

// QueryError identifies a failed Snowflake query without its message, which
// can quote bound values and so must not be logged.
type QueryError struct {
	Code     int
	SQLState string
	QueryID  string
}

// AsQueryError returns the Snowflake error inside err, if there is one.
func AsQueryError(err error) (QueryError, bool) {
	var snowflakeErr *gosnowflake.SnowflakeError
	if !errors.As(err, &snowflakeErr) {
		return QueryError{}, false
	}
	return QueryError{Code: snowflakeErr.Number, SQLState: snowflakeErr.SQLState, QueryID: snowflakeErr.QueryID}, true
}

// isRetryableError returns true for network-level errors that indicate a
// Snowflake S3 chunk download connection was dropped (e.g. by an intermediate
// proxy), as opposed to query-level errors that would fail again on retry.
func isRetryableError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return errors.Is(err, io.EOF) ||
		// wrapped EOF from gosnowflake chunk downloader error chains (also covers "unexpected EOF")
		strings.Contains(msg, "eof") ||
		// TCP RST from server or intermediate proxy
		strings.Contains(msg, "connection reset") ||
		// write to a connection closed by the remote side
		strings.Contains(msg, "broken pipe") ||
		// stale connection from the pool reused after server closed it
		strings.Contains(msg, "use of closed network connection") ||
		// TCP/TLS dial or read deadline exceeded
		strings.Contains(msg, "i/o timeout") ||
		// transient DNS or TCP connect failure
		strings.Contains(msg, "connection refused") ||
		// HTTP/2 GOAWAY from server or proxy during download
		strings.Contains(msg, "server closed connection") ||
		// gosnowflake retryHTTP exhausted its own retries on 5xx or timeout
		strings.Contains(msg, "hanging?")
}

// queryRows executes a Snowflake query and scans the results into a slice of T.
//
// When query results are large, Snowflake stores them as chunks in S3 and returns
// pre-signed URLs to download them. If those URLs consistently fail (e.g. the
// network path to that S3 node is blocked by a proxy), the gosnowflake driver's
// internal chunk-level retries (up to 5) won't help because they reuse the same
// pre-signed URLs. This function retries the entire query with a fresh Snowflake
// connection, which obtains new pre-signed S3 URLs that may route through a
// different network path.
func queryRows[T any](ctx context.Context, oauthToken, query string, args ...any) ([]T, error) {
	return queryRowsIn[T](ctx, oauthToken, "", "", query, args...)
}

// queryRowsIn is queryRows with the session's database and schema set.
func queryRowsIn[T any](
	ctx context.Context, oauthToken, database, schema, query string, args ...any,
) ([]T, error) {
	return queryIn(ctx, oauthToken, database, schema, query, scanRows[T], args...)
}

// queryIn runs a query in a session with database and schema set, and returns
// what scan reads from its rows. It retries as queryRows describes.
func queryIn[T any](
	ctx context.Context, oauthToken, database, schema, query string,
	scan func(*sql.Rows) (T, error), args ...any,
) (T, error) {
	var zero T
	var lastErr error
	for attempt := range maxQueryRetries {
		// each attempt opens a fresh connection, which gets new pre-signed S3 URLs
		result, err := executeQuery(ctx, oauthToken, database, schema, query, scan, args...)
		if err != nil {
			lastErr = err
			// non-network errors (e.g. syntax, auth) won't benefit from retry
			if !isRetryableError(err) {
				return zero, err
			}
			// backoff before next attempt: 3s, 6s
			if attempt < maxQueryRetries-1 {
				select {
				case <-ctx.Done():
					return zero, ctx.Err()
				case <-time.After(time.Duration(attempt+1) * 3 * time.Second):
				}
			}
			continue
		}
		return result, nil
	}
	return zero, fmt.Errorf("failed after %d attempts: %w", maxQueryRetries, lastErr)
}

// executeQuery runs a single query attempt: open connection, query, scan, close.
func executeQuery[T any](
	ctx context.Context, oauthToken, database, schema, query string,
	scan func(*sql.Rows) (T, error), args ...any,
) (T, error) {
	var zero T
	db, err := openConnectionIn(oauthToken, database, schema)
	if err != nil {
		return zero, err
	}
	defer func() { _ = db.Close() }()

	queryStart := time.Now()
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		logQueryDuration(ctx, queryStart, err)
		return zero, fmt.Errorf("query failed: %w", err)
	}
	defer func() { _ = rows.Close() }()

	result, err := scan(rows)
	logQueryDuration(ctx, queryStart, err)
	return result, err
}

// logQueryDuration logs how long Snowflake took to run a query and return its
// rows, connection setup excluded. The query text is left out: it can carry a
// large vector literal.
func logQueryDuration(ctx context.Context, start time.Time, err error) {
	logger.FromContext(ctx).Info("snowflake query finished",
		"duration_ms", time.Since(start).Milliseconds(), "failed", err != nil)
}
