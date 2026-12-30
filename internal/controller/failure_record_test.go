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
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	operatorv1alpha1 "github.com/redhat-data-and-ai/unstructured-data-controller/api/v1alpha1"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/docling"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/unstructured"
)

type fakeOutputs struct {
	files       map[string]string
	existsErr   error
	retrieveErr error
	storeErr    error
}

func (f fakeOutputs) Exists(_ context.Context, filePath string) (bool, error) {
	_, ok := f.files[filePath]
	return ok, f.existsErr
}

func (f fakeOutputs) Retrieve(_ context.Context, filePath string) ([]byte, error) {
	return []byte(f.files[filePath]), f.retrieveErr
}

func (f fakeOutputs) Store(_ context.Context, filePath string, data []byte) error {
	if f.storeErr == nil {
		f.files[filePath] = string(data)
	}
	return f.storeErr
}

// A failure record may only replace a missing output or a different earlier
// failure, and is written once, so each new one moves FilesProcessed once.
func TestStoreFailureRecord(t *testing.T) {
	stored := func(body string) fakeOutputs { return fakeOutputs{files: map[string]string{"out": body}} }
	record := map[string]string{"error": "boom"}
	const recordJSON = `{"error":"boom"}`
	timeout := errors.New("timeout")

	tests := []struct {
		name      string
		store     fakeOutputs
		usable    func([]byte) bool
		wantWrite bool
		wantErr   string
		wantFile  string
	}{
		{name: "written when there is no output", store: fakeOutputs{files: map[string]string{}}, usable: hasConvertedContent,
			wantWrite: true, wantFile: recordJSON},
		{name: "an earlier conversion failure is replaced",
			store: stored(`{"convertedDocument":{"metadata":{"error":"old"}}}`), usable: hasConvertedContent,
			wantWrite: true, wantFile: recordJSON},
		{name: "the same record is not written again", store: stored(recordJSON), usable: hasConvertedContent,
			wantFile: recordJSON},
		{name: "a converted file with content is kept",
			store: stored(`{"convertedDocument":{"content":{"markdown":"# a"}}}`), usable: hasConvertedContent,
			wantFile: `{"convertedDocument":{"content":{"markdown":"# a"}}}`},
		{name: "a chunks file with chunks is kept",
			store: stored(`{"chunksDocument":{"chunks":{"text":["a"]}}}`), usable: hasChunks,
			wantFile: `{"chunksDocument":{"chunks":{"text":["a"]}}}`},
		{name: "an earlier chunking failure is replaced",
			store: stored(`{"chunksDocument":{"metadata":{"error":"old"}}}`), usable: hasChunks,
			wantWrite: true, wantFile: recordJSON},
		{name: "an embeddings file with vectors is kept",
			store: stored(`{"embeddingDocument":{"embeddings":[{"text":"a"}]}}`), usable: hasEmbeddings,
			wantFile: `{"embeddingDocument":{"embeddings":[{"text":"a"}]}}`},
		{name: "an earlier embedding failure is replaced",
			store: stored(`{"embeddingDocument":{"metadata":{"error":"old"}}}`), usable: hasEmbeddings,
			wantWrite: true, wantFile: recordJSON},
		{name: "output that cannot be checked is an error",
			store: fakeOutputs{files: map[string]string{}, existsErr: timeout}, usable: hasConvertedContent,
			wantErr: "checking out before recording a failure: timeout"},
		{name: "output that cannot be read is an error",
			store: fakeOutputs{files: map[string]string{"out": "x"}, retrieveErr: timeout}, usable: hasConvertedContent,
			wantErr: "reading out before recording a failure: timeout", wantFile: "x"},
		{name: "a failed store is an error",
			store: fakeOutputs{files: map[string]string{}, storeErr: timeout}, usable: hasConvertedContent,
			wantErr: "storing failure record out: timeout"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			written, err := storeFailureRecord(context.Background(), test.store, "out", record, test.usable)
			if test.wantErr != "" {
				require.EqualError(t, err, test.wantErr)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, test.wantWrite, written)
			assert.Equal(t, test.wantFile, test.store.files["out"])
		})
	}
}

// The reason is shown to pipeline readers, so it never carries the error text.
func TestConversionRequestFailureReason(t *testing.T) {
	refused := errors.New(`Post "http://docling.example.com:5001/v1/convert": dial tcp 10.0.0.7:5001: connect: connection refused`)
	assert.Equal(t, "conversion request failed: docling unavailable", conversionRequestFailureReason(refused))
	assert.Equal(t, "conversion request rejected: docling returned HTTP 422",
		conversionRequestFailureReason(fmt.Errorf("submitting: %w",
			&docling.DoclingHTTPError{StatusCode: 422, Endpoint: "http://docling.example.com:5001"})))
}

// A failure record is labelled with the tool the strategy uses, and must not
// pass for the finished output of a running job under that same tool.
func TestChunksAlreadyWrittenIgnoresFailureRecords(t *testing.T) {
	config := operatorv1alpha1.ChunksGeneratorConfig{Strategy: operatorv1alpha1.ChunkingStrategyDoclingHybrid}
	job := operatorv1alpha1.ChunkJob{FilePath: "a.json", ChunksGeneratorConfig: config}
	converted := &unstructured.ConvertedFileMetadata{RawFilePath: "a.pdf", FileIdentifier: "v1"}
	metadata := &unstructured.ChunksFileMetadata{
		ChunkingTool: unstructured.ChunkingToolForStrategy(config.Strategy), ChunksGeneratorConfig: config,
		ConvertedFileMetadata: converted,
	}
	stored := func(document unstructured.ChunksDocument) fakeOutputs {
		return chunksAndConvertedFiles(t, document, converted)
	}

	tests := []struct {
		name  string
		store fakeOutputs
		want  bool
	}{
		{"chunks from this job's tool and config", stored(unstructured.ChunksDocument{
			Metadata: metadata, Chunks: &unstructured.Chunks{Text: []string{"a"}}}), true},
		{"a failure record with the same label", stored(unstructured.ChunksDocument{Metadata: &unstructured.ChunksFileMetadata{
			ChunkingTool: metadata.ChunkingTool, ChunksGeneratorConfig: config, Error: "chunking failed"}}), false},
		{"no chunks file yet", fakeOutputs{files: map[string]string{}}, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			written, err := chunksAlreadyWritten(context.Background(), job, "out", test.store)
			require.NoError(t, err)
			assert.Equal(t, test.want, written)
		})
	}
}

// Chunks left from an earlier conversion of the file must not pass for a
// running job's output, or the job is forgotten unpolled and its slot leaks.
func TestChunksAlreadyWrittenRequiresCurrentConversion(t *testing.T) {
	config := operatorv1alpha1.ChunksGeneratorConfig{Strategy: operatorv1alpha1.ChunkingStrategyDoclingHybrid}
	job := operatorv1alpha1.ChunkJob{FilePath: "a.json", ChunksGeneratorConfig: config}
	current := &unstructured.ConvertedFileMetadata{RawFilePath: "a.pdf", FileIdentifier: "v2"}
	chunksOf := func(converted *unstructured.ConvertedFileMetadata) unstructured.ChunksDocument {
		return unstructured.ChunksDocument{
			Metadata: &unstructured.ChunksFileMetadata{
				ChunkingTool: unstructured.ChunkingToolForStrategy(config.Strategy), ChunksGeneratorConfig: config,
				ConvertedFileMetadata: converted,
			},
			Chunks: &unstructured.Chunks{Text: []string{"a"}},
		}
	}
	otherDocling := *current
	otherDocling.DoclingConfig = operatorv1alpha1.DoclingConfig{DoOCR: true}

	tests := []struct {
		name    string
		store   fakeOutputs
		want    bool
		wantErr string
	}{
		{name: "chunks of the current conversion",
			store: chunksAndConvertedFiles(t, chunksOf(current), current), want: true},
		{name: "chunks of an earlier conversion of the file",
			store: chunksAndConvertedFiles(t, chunksOf(&unstructured.ConvertedFileMetadata{
				RawFilePath: "a.pdf", FileIdentifier: "v1"}), current)},
		{name: "chunks of a conversion under another docling config",
			store: chunksAndConvertedFiles(t, chunksOf(&otherDocling), current)},
		{name: "chunks with no record of their conversion",
			store: chunksAndConvertedFiles(t, chunksOf(nil), current)},
		{name: "a converted file that cannot be read is an error",
			store:   chunksAndConvertedFiles(t, chunksOf(current), nil),
			wantErr: "decoding converted file a.json: unexpected end of JSON input"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			written, err := chunksAlreadyWritten(context.Background(), job, "out", test.store)
			if test.wantErr != "" {
				require.EqualError(t, err, test.wantErr)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, test.want, written)
		})
	}
}

// chunksAndConvertedFiles stores document at "out" and, unless converted is
// nil, a converted file with that metadata at "a.json".
func chunksAndConvertedFiles(
	t *testing.T, document unstructured.ChunksDocument, converted *unstructured.ConvertedFileMetadata,
) fakeOutputs {
	t.Helper()
	chunks, err := json.Marshal(unstructured.ChunksFile{ChunksDocument: &document})
	require.NoError(t, err)
	files := map[string]string{"out": string(chunks)}
	if converted != nil {
		convertedFile, err := json.Marshal(unstructured.ConvertedFile{ConvertedDocument: &unstructured.ConvertedDocument{
			Metadata: converted, Content: &unstructured.Content{Markdown: "a"},
		}})
		require.NoError(t, err)
		files["a.json"] = string(convertedFile)
	}
	return fakeOutputs{files: files}
}

// A chunks file that cannot be decoded is an error, not a failure record
// stored without the file's metadata.
func TestStoreEmbeddingFailure(t *testing.T) {
	vectorEmbeddingsGeneratorCR := &operatorv1alpha1.VectorEmbeddingsGenerator{}
	recordPath := unstructured.RemapToOutputDir("chunks/a.json", "chunks", "embeddings")

	t.Run("a malformed chunks file is an error", func(t *testing.T) {
		outputs := fakeOutputs{files: map[string]string{"chunks/a.json": "{not json"}}

		written, err := storeEmbeddingFailure(context.Background(), outputs, vectorEmbeddingsGeneratorCR,
			"chunks/a.json", "chunks", "embeddings", "embedding failed")

		require.ErrorContains(t, err, "decoding chunks/a.json to record an embedding failure")
		assert.False(t, written)
		assert.NotContains(t, outputs.files, recordPath)
	})

	t.Run("a valid chunks file is recorded with its metadata", func(t *testing.T) {
		chunks, err := json.Marshal(unstructured.ChunksFile{ChunksDocument: &unstructured.ChunksDocument{
			Metadata: &unstructured.ChunksFileMetadata{
				ConvertedFileMetadata: &unstructured.ConvertedFileMetadata{FileName: "a.pdf"},
			},
		}})
		require.NoError(t, err)
		outputs := fakeOutputs{files: map[string]string{"chunks/a.json": string(chunks)}}

		written, err := storeEmbeddingFailure(context.Background(), outputs, vectorEmbeddingsGeneratorCR,
			"chunks/a.json", "chunks", "embeddings", "embedding failed")

		require.NoError(t, err)
		assert.True(t, written)
		var record unstructured.EmbeddingsFile
		require.NoError(t, json.Unmarshal([]byte(outputs.files[recordPath]), &record))
		assert.Equal(t, "embedding failed", record.EmbeddingDocument.Metadata.Error)
		assert.Equal(t, "a.pdf", record.EmbeddingDocument.Metadata.ConvertedFileMetadata.FileName)
	})
}
