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
	"unicode/utf8"
)

// maxSpokenRunes is how long one stamped line may be. A chunker that splits a
// longer line keeps the time only on the first piece, so the rest is written
// as its own text item with the same cue. 400 runes stays inside a small
// embedding window.
const maxSpokenRunes = 400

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

// The speaker sits in «», so a colon in the words is not read as a speaker.
var cueLine = regexp.MustCompile(`^\[(\d+\.\d{3})-(\d+\.\d{3})\](?: «([^»]*)»)? (.+)$`)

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
		return head + " «" + c.Voice + "» " + c.Text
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
	next := make([]any, 0, len(items))
	stamped := false
	for _, item := range items {
		fields, ok := item.(map[string]any)
		if !ok {
			next = append(next, item)
			continue
		}
		words := asString(fields["text"])
		cue, ok := cueFrom(fields["source"], words)
		if !ok {
			next = append(next, item)
			if words != "" {
				lines = append(lines, words)
			}
			continue
		}
		for i, piece := range splitSpoken(words) {
			target := fields
			if i > 0 {
				target = cloneItem(fields)
			}
			cue.Text = piece
			line := cue.Line()
			target["text"] = line
			if _, present := target["orig"]; present {
				target["orig"] = line
			}
			next = append(next, target)
			lines = append(lines, line)
		}
		stamped = true
	}
	parsed["texts"] = next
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

func cloneItem(fields map[string]any) map[string]any {
	clone := make(map[string]any, len(fields))
	for key, value := range fields {
		clone[key] = value
	}
	return clone
}

// splitSpoken breaks words on spaces so each piece can carry its own cue.
// A single word longer than the limit is split by rune.
func splitSpoken(words string) []string {
	words = strings.TrimSpace(words)
	if words == "" || utf8.RuneCountInString(words) <= maxSpokenRunes {
		return []string{words}
	}
	var parts []string
	var current []string
	runes := 0
	flush := func() {
		if len(current) == 0 {
			return
		}
		parts = append(parts, strings.Join(current, " "))
		current = nil
		runes = 0
	}
	for _, word := range strings.Fields(words) {
		wordRunes := utf8.RuneCountInString(word)
		if runes > 0 && runes+1+wordRunes > maxSpokenRunes {
			flush()
		}
		if wordRunes > maxSpokenRunes {
			flush()
			parts = append(parts, splitRunes(word, maxSpokenRunes)...)
			continue
		}
		if runes > 0 {
			runes++
		}
		current = append(current, word)
		runes += wordRunes
	}
	flush()
	if len(parts) == 0 {
		return []string{words}
	}
	return parts
}

func splitRunes(word string, limit int) []string {
	var parts []string
	buf := make([]rune, 0, limit)
	for _, r := range word {
		if len(buf) == limit {
			parts = append(parts, string(buf))
			buf = buf[:0]
		}
		buf = append(buf, r)
	}
	if len(buf) > 0 {
		parts = append(parts, string(buf))
	}
	return parts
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
