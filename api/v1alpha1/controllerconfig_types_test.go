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

import "testing"

func TestAudioDoclingTaskLimit(t *testing.T) {
	two := 2
	zero := 0

	tests := []struct {
		name  string
		limit *int
		want  int
	}{
		{name: "an unset field reads as 4", limit: nil, want: DefaultMaxConcurrentAudioDoclingTasks},
		{name: "a set field is used", limit: &two, want: 2},
		{name: "a non-positive field reads as 4", limit: &zero, want: DefaultMaxConcurrentAudioDoclingTasks},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spec := ControllerConfigSpec{MaxConcurrentAudioDoclingTasks: tt.limit}
			if got := spec.AudioDoclingTaskLimit(); got != tt.want {
				t.Errorf("AudioDoclingTaskLimit() = %d, want %d", got, tt.want)
			}
		})
	}
}

// Objects built in Go skip the API server, so an unset field must read as the
// documented default.
func TestSourceCrawlerFilesPerUpdate(t *testing.T) {
	ten, fiveHundred := int32(10), int32(500)

	tests := []struct {
		name  string
		files *int32
		want  int64
	}{
		{name: "an unset field reads as 15", files: nil, want: 15},
		{name: "the minimum is used as is", files: &ten, want: 10},
		{name: "a set field is used", files: &fiveHundred, want: 500},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spec := ControllerConfigSpec{SourceCrawlerFilesPerStatusUpdate: tt.files}
			if got := spec.SourceCrawlerFilesPerUpdate(); got != tt.want {
				t.Errorf("SourceCrawlerFilesPerUpdate() = %d, want %d", got, tt.want)
			}
		})
	}
}
