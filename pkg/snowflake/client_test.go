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
	"errors"
	"fmt"
	"testing"

	"github.com/snowflakedb/gosnowflake"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The driver would otherwise log failed queries, and a failed search query's
// message can quote the caller's regex.
func TestConnectionConfigSilencesTheDriverLog(t *testing.T) {
	t.Setenv("SNOWFLAKE_ACCOUNT", "test-account")
	t.Setenv("SNOWFLAKE_WAREHOUSE", "")

	cfg, err := connectionConfig("token", "DOCS_DB", "MARTS")
	require.NoError(t, err)
	dsn, err := gosnowflake.DSN(cfg)
	require.NoError(t, err)

	assert.Contains(t, dsn, "tracing=OFF")
	assert.Equal(t, "DEFAULT", cfg.Warehouse)
	assert.Equal(t, "DOCS_DB", cfg.Database)
}

func TestConnectionConfigNeedsAnAccount(t *testing.T) {
	t.Setenv("SNOWFLAKE_ACCOUNT", "")

	_, err := connectionConfig("token", "", "")

	require.EqualError(t, err, "SNOWFLAKE_ACCOUNT environment variable not set")
}

func TestAsQueryError(t *testing.T) {
	snowflakeErr := &gosnowflake.SnowflakeError{
		Number: 100048, SQLState: "2201B", QueryID: "01b2-query", Message: "Invalid regular expression: 'secret'",
	}

	tests := []struct {
		name   string
		err    error
		want   QueryError
		wantOK bool
	}{
		{
			name:   "a wrapped driver error yields its code, state and query ID",
			err:    fmt.Errorf("failed after 3 attempts: %w", fmt.Errorf("query failed: %w", snowflakeErr)),
			want:   QueryError{Code: 100048, SQLState: "2201B", QueryID: "01b2-query"},
			wantOK: true,
		},
		{
			name: "any other error is not a query error",
			err:  errors.New("connection reset by peer"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := AsQueryError(tt.err)
			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.want, got)
		})
	}
}
