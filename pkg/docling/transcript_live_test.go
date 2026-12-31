//go:build live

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

package docling

import (
	"context"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/embedding"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"
)

func init() {
	ctrllog.SetLogger(logr.Discard())
}

// TestLivePublicAudioFiles runs public audio, and only the audio, through the
// same convert and stamp path a recording takes. A non-audio file in the set
// fails the test.
func TestLivePublicAudioFiles(t *testing.T) {
	fetchBase := os.Getenv("AUDIO_FETCH_BASE")
	doclingURL := os.Getenv("DOCLING_URL")
	if fetchBase == "" || doclingURL == "" {
		t.Fatal("AUDIO_FETCH_BASE and DOCLING_URL are required")
	}
	files, err := audioOnly(liveAudioRoot)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Fatal("no audio files")
	}

	client := NewClientFromURL(&ClientConfig{
		URL:                   doclingURL,
		MaxConcurrentRequests: 1,
		HTTPTimeout:           3 * time.Minute,
	})
	ctx := context.Background()
	var first []byte
	var firstLine string
	t.Logf("audio files %d", len(files))
	for _, file := range files {
		stamped, line := transcribeAudio(ctx, t, client, fetchBase, file)
		if stamped == nil || first != nil {
			continue
		}
		first = stamped
		firstLine = line
	}
	if first == nil {
		t.Fatal("no recording produced timed speech")
	}
	chunkStampedAudio(ctx, t, client, first)
	embedStampedLine(ctx, t, firstLine)
}

// liveAudioRoot is the local copy of the public audio. It is fixed so the
// live test cannot be pointed at an arbitrary path.
const liveAudioRoot = "/tmp/audio-public"

func audioOnly(root string) ([]string, error) {
	var files []string
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			return nil
		}
		if !IsAudio(path) {
			return fmt.Errorf("audio set contains a non-audio file: %s", path)
		}
		files = append(files, path)
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(files)
	return files, nil
}

func liveAudioOptions() DoclingConfig {
	return DoclingConfig{
		FromFormats:     []string{"audio"},
		ToFormats:       []string{"md", "json"},
		ImageExportMode: "referenced",
		PDFBackend:      "docling_parse",
		TableMode:       "accurate",
		OCRLang:         []string{},
		AsrPreset:       DefaultASRPreset,
	}
}

func transcribeAudio(
	ctx context.Context, t *testing.T, client *Client, fetchBase, file string,
) ([]byte, string) {
	t.Helper()
	rel, err := filepath.Rel(liveAudioRoot, file)
	if err != nil {
		t.Fatal(err)
	}
	fileURL, err := url.JoinPath(fetchBase, filepath.ToSlash(rel))
	if err != nil {
		t.Fatal(err)
	}
	accepted, err := client.ConvertFile(ctx, fileURL, liveAudioOptions())
	if err != nil {
		t.Fatalf("submit %s: %v", rel, err)
	}
	response := waitForAudio(ctx, t, client, accepted.TaskID, rel)
	document := response.Document.JSONDocument()
	if document == nil {
		t.Fatalf("%s: conversion returned no document", rel)
	}
	stamped, markdown, ok := StampTranscript(document)
	if !ok {
		t.Errorf("%s: docling returned no timed speech", rel)
		return nil, ""
	}
	lines := strings.Split(markdown, "\n")
	voices := 0
	for _, line := range lines {
		cue, parsed := ParseCue(line)
		if !parsed || strings.TrimSpace(cue.Text) == "" {
			t.Fatalf("%s: line is not timed speech: %q", rel, line)
		}
		if cue.Voice != "" {
			voices++
		}
	}
	t.Logf("%s cues=%d voices=%d", rel, len(lines), voices)
	for _, line := range lines {
		t.Logf("  %s", line)
	}
	return stamped, lines[0]
}

func waitForAudio(ctx context.Context, t *testing.T, client *Client, taskID, rel string) *DoclingResponse {
	t.Helper()
	deadline := time.Now().Add(4 * time.Minute)
	for time.Now().Before(deadline) {
		status, response, err := client.GetConvertedFile(ctx, taskID)
		if err != nil {
			t.Fatalf("poll %s: %v", rel, err)
		}
		switch status {
		case TaskStatusSuccess, TaskStatusPartialSuccess:
			return response
		case TaskStatusFailure, TaskStatusSkipped:
			t.Fatalf("%s: docling status %s", rel, status)
		default:
			time.Sleep(2 * time.Second)
		}
	}
	t.Fatalf("%s: timed out", rel)
	return nil
}

func chunkStampedAudio(ctx context.Context, t *testing.T, client *Client, document []byte) {
	t.Helper()
	accepted, err := client.ChunkDoclingDocument(ctx, "audio.json", document, ChunkingOptions{
		Tokenizer:      "sentence-transformers/all-MiniLM-L6-v2",
		MaxTokens:      2048,
		IncludeRawText: true,
	})
	if err != nil {
		t.Fatalf("submit chunk: %v", err)
	}
	deadline := time.Now().Add(3 * time.Minute)
	for time.Now().Before(deadline) {
		status, chunks, err := client.GetChunks(ctx, accepted.TaskID)
		if err != nil {
			t.Fatalf("chunk: %v", err)
		}
		if status == TaskStatusPending || status == TaskStatusStarted {
			time.Sleep(2 * time.Second)
			continue
		}
		if len(chunks.Chunks) == 0 {
			t.Fatal("chunker returned no chunks")
		}
		raw := chunks.Chunks[0].RawText
		if _, ok := ParseCue(strings.Split(raw, "\n")[0]); !ok {
			t.Fatalf("chunk text lost the time: %q", raw)
		}
		t.Logf("chunk raw_text keeps the time (%d chunks)", len(chunks.Chunks))
		return
	}
	t.Fatal("chunk timed out")
}

func embedStampedLine(ctx context.Context, t *testing.T, line string) {
	t.Helper()
	endpoint := os.Getenv("NOMIC_ENDPOINT")
	apiKey := os.Getenv("NOMIC_API_KEY")
	model := os.Getenv("NOMIC_MODEL")
	if endpoint == "" || apiKey == "" || model == "" {
		t.Fatal("NOMIC_ENDPOINT, NOMIC_API_KEY and NOMIC_MODEL are required")
	}
	client := embedding.NewHTTPClient(&embedding.HTTPClientConfig{
		Endpoint:   endpoint,
		AuthFormat: "Bearer",
		APIKey:     apiKey,
		ModelName:  model,
	})
	result, err := client.GenerateEmbeddings(ctx, []string{line}, "")
	if err != nil {
		t.Fatal(err)
	}
	if result.Count != 1 || len(result.Embeddings) != 1 || len(result.Embeddings[0]) != 768 {
		t.Fatalf("expected one 768-d vector, got count %d", result.Count)
	}
	t.Logf("embedded stamped line dim=%d", len(result.Embeddings[0]))
}
