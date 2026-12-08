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

package controller

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
)

type fakeOutputs struct {
	files       map[string]string
	existsErr   error
	retrieveErr error
}

func (f fakeOutputs) Exists(_ context.Context, filePath string) (bool, error) {
	_, ok := f.files[filePath]
	return ok, f.existsErr
}

func (f fakeOutputs) Retrieve(_ context.Context, filePath string) ([]byte, error) {
	return []byte(f.files[filePath]), f.retrieveErr
}

// A failure record may only replace a missing output or an earlier failure.
func TestHasUsableOutput(t *testing.T) {
	stored := func(body string) fakeOutputs { return fakeOutputs{files: map[string]string{"out": body}} }
	timeout := errors.New("timeout")

	tests := []struct {
		name   string
		store  fakeOutputs
		usable func([]byte) bool
		want   bool
	}{
		{"no output yet", fakeOutputs{}, hasConvertedContent, false},
		{"a converted file with content is kept",
			stored(`{"convertedDocument":{"content":{"markdown":"# a"}}}`), hasConvertedContent, true},
		{"an earlier conversion failure is replaced",
			stored(`{"convertedDocument":{"metadata":{"error":"boom"}}}`), hasConvertedContent, false},
		{"a chunks file with chunks is kept",
			stored(`{"chunksDocument":{"chunks":{"text":["a"]}}}`), hasChunks, true},
		{"an earlier chunking failure is replaced",
			stored(`{"chunksDocument":{"metadata":{"error":"boom"}}}`), hasChunks, false},
		{"an embeddings file with vectors is kept",
			stored(`{"embeddingDocument":{"embeddings":[{"text":"a"}]}}`), hasEmbeddings, true},
		{"an earlier embedding failure is replaced",
			stored(`{"embeddingDocument":{"metadata":{"error":"boom"}}}`), hasEmbeddings, false},
		{"output that cannot be checked is kept", fakeOutputs{existsErr: timeout}, hasConvertedContent, true},
		{"output that cannot be read is kept",
			fakeOutputs{files: map[string]string{"out": ""}, retrieveErr: timeout}, hasConvertedContent, true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, hasUsableOutput(context.Background(), test.store, "out", test.usable))
		})
	}
}
