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
	"encoding/json"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestStampTranscriptWritesTheTimeIntoTheText(t *testing.T) {
	raw := []byte(`{
		"texts": [{
			"text": "What's the weather like?",
			"orig": "What's the weather like?",
			"source": [{"kind": "track", "start_time": 0, "end_time": 1.18, "voice": "Mary"}],
			"prov": []
		}],
		"pages": {"1": {"page_no": 1}}
	}`)

	stamped, markdown, ok := StampTranscript(raw)
	if !ok {
		t.Fatal("expected a transcript")
	}
	want := "[0.000-1.180] «Mary» What's the weather like?"
	if markdown != want {
		t.Fatalf("markdown = %q", markdown)
	}
	var parsed map[string]any
	if err := json.Unmarshal(stamped, &parsed); err != nil {
		t.Fatal(err)
	}
	if _, present := parsed["pages"]; !present {
		t.Fatal("stamp dropped the rest of the document")
	}
	cue, ok := ParseCue(want)
	if !ok || cue.Voice != "Mary" || cue.Text != "What's the weather like?" || cue.End != 1.18 {
		t.Fatalf("parsed %+v ok=%v", cue, ok)
	}
}

func TestStampTranscriptAcceptsOneTrackObject(t *testing.T) {
	raw := []byte(`{"texts":[{"text":"Tuesday","source":{"kind":"track","start_time":1.5,"end_time":2}}]}`)
	_, markdown, ok := StampTranscript(raw)
	if !ok || markdown != "[1.500-2.000] Tuesday" {
		t.Fatalf("markdown = %q ok=%v", markdown, ok)
	}
}

func TestParseCueKeepsAColonInTheWords(t *testing.T) {
	line := Cue{Start: 1, End: 2, Text: "Note: bring water"}.Line()
	cue, ok := ParseCue(line)
	if !ok || cue.Voice != "" || cue.Text != "Note: bring water" {
		t.Fatalf("parsed %+v ok=%v from %q", cue, ok, line)
	}

	spoken := Cue{Start: 1, End: 2, Voice: "Speaker 1", Text: "Note: bring water"}.Line()
	cue, ok = ParseCue(spoken)
	if !ok || cue.Voice != "Speaker 1" || cue.Text != "Note: bring water" {
		t.Fatalf("spoken %+v ok=%v from %q", cue, ok, spoken)
	}
}

func TestStampTranscriptRepeatsTheCueOnALongLine(t *testing.T) {
	words := strings.Repeat("word ", 200)
	raw := []byte(`{"texts":[{"text":"` + words + `","source":{"kind":"track","start_time":1,"end_time":9}}]}`)
	stamped, markdown, ok := StampTranscript(raw)
	if !ok {
		t.Fatal("expected a transcript")
	}
	var parsed map[string]any
	if err := json.Unmarshal(stamped, &parsed); err != nil {
		t.Fatal(err)
	}
	items, ok := parsed["texts"].([]any)
	if !ok || len(items) < 2 {
		t.Fatalf("texts = %#v", parsed["texts"])
	}
	for _, line := range strings.Split(markdown, "\n") {
		cue, parsedOK := ParseCue(line)
		if !parsedOK || cue.Start != 1 || cue.End != 9 || cue.Voice != "" {
			t.Fatalf("line %q parsed %+v", line, cue)
		}
		if utf8.RuneCountInString(line) > maxSpokenRunes+len("[1.000-9.000] ") {
			t.Fatalf("line is still too long: %d", utf8.RuneCountInString(line))
		}
	}
}

func TestStampTranscriptLeavesADocumentAlone(t *testing.T) {
	raw := []byte(`{"texts":[{"text":"a paragraph","prov":[{"page_no":1}]}]}`)
	got, markdown, ok := StampTranscript(raw)
	if ok || markdown != "" || string(got) != string(raw) {
		t.Fatal("a page document was rewritten")
	}
}
