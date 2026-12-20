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
	"testing"
	"time"
)

// Objects built in Go skip the API server, so an unset field must read as the
// documented default.
func TestSourceCrawlerProgressInterval(t *testing.T) {
	ten, sixHundred := int32(10), int32(600)

	tests := []struct {
		name    string
		seconds *int32
		want    time.Duration
	}{
		{name: "an unset field reads as five minutes", seconds: nil, want: 5 * time.Minute},
		{name: "the minimum is used as is", seconds: &ten, want: 10 * time.Second},
		{name: "a set field is converted from seconds", seconds: &sixHundred, want: 10 * time.Minute},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spec := ControllerConfigSpec{SourceCrawlerProgressIntervalSeconds: tt.seconds}
			if got := spec.SourceCrawlerProgressInterval(); got != tt.want {
				t.Errorf("SourceCrawlerProgressInterval() = %v, want %v", got, tt.want)
			}
		})
	}
}
