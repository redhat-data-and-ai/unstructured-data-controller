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
	"bytes"
	"encoding/json"
	"fmt"
	"path"
	"regexp"
	"strconv"
	"strings"
)

// DefaultASRPreset is the speech model used when a recording does not name one
// and no audio docling service is configured. It transcribes and leaves the
// speaker empty.
const DefaultASRPreset = "whisper_tiny"

// SpeakerASRPreset is the speech model the audio docling service runs. It
// writes a speaker label and phrase times. The label is Speaker 1, Speaker 2,
// in order of appearance.
const SpeakerASRPreset = "granite_speech_4_1_2b_plus"

// Cue is one spoken line from docling's native transcript.
// Times are seconds, which is the unit on a track source.
type Cue struct {
	Start float64
	End   float64
	Voice string
	Text  string
}

var cueLine = regexp.MustCompile(`^\[(\d+\.\d{3})-(\d+\.\d{3})\] (?:([^:\n]+): )?(.+)$`)

// IsAudio reports whether path is a recording docling transcribes natively.
func IsAudio(filePath string) bool {
	switch strings.ToLower(path.Ext(filePath)) {
	case ".wav", ".mp3", ".m4a", ".aac", ".flac", ".ogg":
		return true
	default:
		return false
	}
}

// Line is the text a chunk embeds: the time, the speaker when docling named one, and the words.
func (c Cue) Line() string {
	head := fmt.Sprintf("[%.3f-%.3f]", c.Start, c.End)
	if c.Voice != "" {
		return head + " " + c.Voice + ": " + c.Text
	}
	return head + " " + c.Text
}

// ParseCue reads a line written by Cue.Line. The text is the words alone.
func ParseCue(line string) (Cue, bool) {
	match := cueLine.FindStringSubmatch(strings.TrimSpace(line))
	if match == nil {
		return Cue{}, false
	}
	start, startErr := strconv.ParseFloat(match[1], 64)
	end, endErr := strconv.ParseFloat(match[2], 64)
	if startErr != nil || endErr != nil || end <= start {
		return Cue{}, false
	}
	return Cue{Start: start, End: end, Voice: match[3], Text: match[4]}, true
}

// StampTranscript writes each spoken line back into the document as text.
//
// Chunking and embedding then see the same string a docx chunk sees, with the
// time and speaker in it. A document with no track source is returned unchanged.
func StampTranscript(document []byte) ([]byte, string, bool) {
	if len(bytes.TrimSpace(document)) == 0 {
		return document, "", false
	}
	decoder := json.NewDecoder(bytes.NewReader(document))
	decoder.UseNumber()
	var parsed map[string]any
	if err := decoder.Decode(&parsed); err != nil {
		return document, "", false
	}
	items, ok := parsed["texts"].([]any)
	if !ok {
		return document, "", false
	}

	lines := make([]string, 0, len(items))
	stamped := false
	for _, item := range items {
		fields, ok := item.(map[string]any)
		if !ok {
			continue
		}
		words := asString(fields["text"])
		cue, ok := cueFrom(fields["source"], words)
		if !ok {
			if words != "" {
				lines = append(lines, words)
			}
			continue
		}
		line := cue.Line()
		fields["text"] = line
		if _, present := fields["orig"]; present {
			fields["orig"] = line
		}
		lines = append(lines, line)
		stamped = true
	}
	if !stamped {
		return document, "", false
	}
	encoded, err := json.Marshal(parsed)
	if err != nil {
		return document, "", false
	}
	return encoded, strings.Join(lines, "\n"), true
}

func cueFrom(source any, words string) (Cue, bool) {
	if strings.TrimSpace(words) == "" {
		return Cue{}, false
	}
	var fields map[string]any
	switch value := source.(type) {
	case map[string]any:
		fields = value
	case []any:
		if len(value) == 0 {
			return Cue{}, false
		}
		first, ok := value[0].(map[string]any)
		if !ok {
			return Cue{}, false
		}
		fields = first
	default:
		return Cue{}, false
	}
	if kind := asString(fields["kind"]); kind != "" && kind != "track" {
		return Cue{}, false
	}
	start, startOK := asFloat(fields["start_time"])
	end, endOK := asFloat(fields["end_time"])
	if !startOK || !endOK || end <= start {
		return Cue{}, false
	}
	return Cue{Start: start, End: end, Voice: strings.TrimSpace(asString(fields["voice"])), Text: words}, true
}

func asString(value any) string {
	text, ok := value.(string)
	if !ok {
		return ""
	}
	return text
}

func asFloat(value any) (float64, bool) {
	switch number := value.(type) {
	case json.Number:
		parsed, err := number.Float64()
		return parsed, err == nil
	case float64:
		return number, true
	default:
		return 0, false
	}
}
