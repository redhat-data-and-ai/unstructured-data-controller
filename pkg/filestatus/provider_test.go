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

package filestatus

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestCheckStatusFilter(t *testing.T) {
	for _, status := range []string{"", "succeeded", "failed", "inaccessible", "deleted", "skipped"} {
		assert.NoError(t, CheckStatusFilter(status), "status %q", status)
	}

	for _, status := range []string{"in_progress", "not_reached", "faild"} {
		assert.EqualError(t, CheckStatusFilter(status),
			`invalid status "`+status+`": use succeeded, failed, inaccessible, deleted or skipped`)
	}
}

func TestQueryConfigProviderType(t *testing.T) {
	snowflakeStage := func(name string) StageMV { return StageMV{Name: name, ProviderType: StatusQuerierTypeSnowflake} }

	tests := []struct {
		name    string
		stages  []StageMV
		want    StatusQuerierType
		wantErr string
	}{
		{name: "stages sharing a type are queried with it",
			stages: []StageMV{snowflakeStage("crawl"), snowflakeStage("convert")}, want: StatusQuerierTypeSnowflake},
		{name: "stages of different types cannot be combined",
			stages: []StageMV{snowflakeStage("crawl"), {Name: "embed", ProviderType: "postgres"}},
			wantErr: `stages "crawl" and "embed" use query config types "snowflake" and "postgres", ` +
				"which file status cannot combine"},
		{name: "no stages", wantErr: "no stage records file status"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := QueryConfig{Stages: test.stages}.ProviderType()
			if test.wantErr != "" {
				assert.EqualError(t, err, test.wantErr)
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, test.want, got)
		})
	}
}

func TestIsSourceCrawler(t *testing.T) {
	assert.True(t, StageMV{Type: "SourceCrawler"}.IsSourceCrawler())
	assert.False(t, StageMV{Type: "DocumentProcessor"}.IsSourceCrawler())
	assert.False(t, StageMV{}.IsSourceCrawler())
}
