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
	"errors"
	"testing"

	operatorv1alpha1 "github.com/redhat-data-and-ai/unstructured-data-controller/api/v1alpha1"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/docling"
)

func TestClientForFile(t *testing.T) {
	documents := docling.NewClientFromURL(&docling.ClientConfig{URL: "http://docling:5001", MaxConcurrentRequests: 1})
	recordings := docling.NewClientFromURL(&docling.ClientConfig{URL: "http://audio-docling:5001", MaxConcurrentRequests: 1})
	previousDocument, previousAudio := doclingClient, audioDoclingClient
	t.Cleanup(func() { doclingClient, audioDoclingClient = previousDocument, previousAudio })

	doclingClient = documents
	audioDoclingClient = nil
	if got := clientForFile("stages/crawl/notes.wav"); got != documents {
		t.Fatal("a recording used the audio client when none is configured")
	}
	if got := clientForFile("stages/crawl/notes.pdf"); got != documents {
		t.Fatal("a document left the document client")
	}

	audioDoclingClient = recordings
	if got := clientForFile("stages/crawl/notes.wav"); got != recordings {
		t.Fatal("a recording left the document client")
	}
	if got := clientForFile("stages/crawl/notes.pdf"); got != documents {
		t.Fatal("a document used the audio client")
	}
}

func TestAudioDoclingConfigPreset(t *testing.T) {
	base := docling.DoclingConfig{ToFormats: []string{"md"}}
	previous := audioDoclingClient
	t.Cleanup(func() { audioDoclingClient = previous })

	audioDoclingClient = nil
	without := audioDoclingConfig(base, "meeting.wav")
	if without.AsrPreset != docling.DefaultASRPreset || without.FromFormats[0] != "audio" {
		t.Fatalf("shared docling preset = %#v", without)
	}

	audioDoclingClient = docling.NewClientFromURL(&docling.ClientConfig{
		URL: "http://audio-docling:5001", MaxConcurrentRequests: 1,
	})
	withService := audioDoclingConfig(base, "meeting.wav")
	if withService.AsrPreset != docling.SpeakerASRPreset {
		t.Fatalf("audio service preset = %s", withService.AsrPreset)
	}

	base.AsrPreset = "whisper_small"
	chosen := audioDoclingConfig(base, "meeting.flac")
	if chosen.AsrPreset != "whisper_small" {
		t.Fatalf("explicit preset = %s", chosen.AsrPreset)
	}

	document := audioDoclingConfig(docling.DoclingConfig{AsrPreset: "whisper_tiny"}, "notes.pdf")
	if document.AsrPreset != "whisper_tiny" || document.FromFormats != nil {
		t.Fatalf("document config = %#v", document)
	}
}

func TestClientForJobStaysWithTheServiceThatSubmitted(t *testing.T) {
	documents := docling.NewClientFromURL(&docling.ClientConfig{URL: "http://docling:5001", MaxConcurrentRequests: 1})
	recordings := docling.NewClientFromURL(&docling.ClientConfig{URL: "http://audio-docling:5001", MaxConcurrentRequests: 1})
	previousDocument, previousAudio := doclingClient, audioDoclingClient
	t.Cleanup(func() { doclingClient, audioDoclingClient = previousDocument, previousAudio })
	doclingClient = documents
	audioDoclingClient = nil

	if got := clientForJob(operatorv1alpha1.Job{FilePath: "meeting.wav", AudioService: true}); got != nil {
		t.Fatal("a recording was polled after its service was removed")
	}
	if got := clientForJob(operatorv1alpha1.Job{FilePath: "notes.pdf"}); got != documents {
		t.Fatal("a document left the document client")
	}

	audioDoclingClient = recordings
	if got := clientForJob(operatorv1alpha1.Job{AudioService: true}); got != recordings {
		t.Fatal("a recording left the audio client")
	}
	if got := clientForJob(operatorv1alpha1.Job{FilePath: "meeting.wav"}); got != documents {
		t.Fatal("a task submitted to the document service followed the file extension")
	}
}

func TestTaskShouldBeSubmittedAgain(t *testing.T) {
	if !taskShouldBeSubmittedAgain(docling.ErrSubmitAgain) {
		t.Fatal("a task docling has lost was polled again")
	}
	if !taskShouldBeSubmittedAgain(errRecordingServiceGone) {
		t.Fatal("a task with no recording service was polled on the document service")
	}
	if taskShouldBeSubmittedAgain(errors.New("status unread")) {
		t.Fatal("a transient poll was treated as a lost task")
	}
}
