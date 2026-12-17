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

package v1alpha1

import (
	"errors"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestBoundConditionMessage(t *testing.T) {
	limit := maxConditionMessageBytes
	tests := []struct {
		name      string
		message   string
		wantSame  bool
		wantBytes int
	}{
		{name: "an empty message is kept", message: "", wantSame: true},
		{name: "a short message is kept", message: "failed to list folder", wantSame: true},
		{name: "a message exactly at the limit is kept", message: strings.Repeat("a", limit), wantSame: true},
		{
			name:      "a message one byte over the limit is cut to the limit",
			message:   strings.Repeat("a", limit+1),
			wantBytes: limit,
		},
		{
			name:      "a whole HTTP response body is cut to the limit",
			message:   "verifying the account: " + strings.Repeat("<html>proxy block page</html>", 2000),
			wantBytes: limit,
		},
		{
			// A three-byte rune straddles the cut point, so the cut backs up to
			// its first byte rather than splitting it.
			name:      "the cut never splits a multi-byte character",
			message:   strings.Repeat("a", limit-len(truncatedMarker)-1) + strings.Repeat("€", 10),
			wantBytes: limit - 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := BoundConditionMessage(tt.message)
			if tt.wantSame {
				if got != tt.message {
					t.Error("BoundConditionMessage() changed a message within the limit")
				}
				return
			}
			if len(got) != tt.wantBytes {
				t.Errorf("len(BoundConditionMessage()) = %d, want %d", len(got), tt.wantBytes)
			}
			if !strings.HasSuffix(got, truncatedMarker) {
				t.Errorf("BoundConditionMessage() does not end in %q", truncatedMarker)
			}
			if !utf8.ValidString(got) {
				t.Error("BoundConditionMessage() returned invalid UTF-8")
			}
			if !strings.HasPrefix(tt.message, strings.TrimSuffix(got, truncatedMarker)) {
				t.Error("BoundConditionMessage() is not a prefix of the message")
			}
		})
	}
}

// Every UpdateStatus copies the error into its condition, so each must bound it.
func TestUpdateStatusBoundsTheErrorMessage(t *testing.T) {
	longErr := errors.New(strings.Repeat("x", 3*maxConditionMessageBytes))
	shortErr := errors.New("connection refused")

	tests := []struct {
		name   string
		update func(err error) string
	}{
		{name: "ControllerConfig", update: func(err error) string {
			config := &ControllerConfig{}
			config.UpdateStatus(err)
			return config.Status.Conditions[0].Message
		}},
		{name: "SourceCrawler", update: func(err error) string {
			crawler := &SourceCrawler{}
			crawler.UpdateStatus("crawl failed", err)
			return crawler.Status.Conditions[0].Message
		}},
		{name: "DocumentProcessor", update: func(err error) string {
			processor := &DocumentProcessor{}
			processor.UpdateStatus("conversion failed", err)
			return processor.Status.Conditions[0].Message
		}},
		{name: "ChunksGenerator", update: func(err error) string {
			generator := &ChunksGenerator{}
			generator.UpdateStatus("chunking failed", err)
			return generator.Status.Conditions[0].Message
		}},
		{name: "VectorEmbeddingsGenerator", update: func(err error) string {
			generator := &VectorEmbeddingsGenerator{}
			generator.UpdateStatus("embedding failed", err)
			return generator.Status.Conditions[0].Message
		}},
		{name: "DestinationSyncer", update: func(err error) string {
			syncer := &DestinationSyncer{}
			syncer.UpdateStatus("sync failed", err)
			return syncer.Status.Conditions[0].Message
		}},
		{name: "UnstructuredDataPipeline", update: func(err error) string {
			pipeline := &UnstructuredDataPipeline{}
			pipeline.UpdateStatus("pipeline failed", err)
			return pipeline.Status.Conditions[0].Message
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.update(longErr); len(got) > maxConditionMessageBytes {
				t.Errorf("message is %d bytes, want at most %d", len(got), maxConditionMessageBytes)
			}
			if got := tt.update(shortErr); !strings.HasSuffix(got, shortErr.Error()) {
				t.Errorf("message %q lost the short error", got)
			}
		})
	}
}
