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
	"testing"

	"github.com/stretchr/testify/assert"

	operatorv1alpha1 "github.com/redhat-data-and-ai/unstructured-data-controller/api/v1alpha1"
)

// A repo is skipped only when its last sync stored this commit and config
// cleanly; anything else has to be cloned again.
func TestGitRepoSynced(t *testing.T) {
	const commitSHA, configHash = "commit-2", "config-2"
	tests := []struct {
		name string
		prev operatorv1alpha1.GitRepoStatus
		want bool
	}{
		{
			name: "the same commit and config after a clean sync",
			prev: operatorv1alpha1.GitRepoStatus{CommitSHA: commitSHA, ConfigHash: configHash},
			want: true,
		},
		{
			name: "the same commit and config after a failed sync",
			prev: operatorv1alpha1.GitRepoStatus{
				CommitSHA: commitSHA, ConfigHash: configHash, Error: "sync partially failed: put refused",
			},
		},
		{
			name: "a new commit",
			prev: operatorv1alpha1.GitRepoStatus{CommitSHA: "commit-1", ConfigHash: configHash},
		},
		{
			name: "a changed config",
			prev: operatorv1alpha1.GitRepoStatus{CommitSHA: commitSHA, ConfigHash: "config-1"},
		},
		{
			name: "a repo never synced",
			prev: operatorv1alpha1.GitRepoStatus{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, gitRepoSynced(tt.prev, commitSHA, configHash))
		})
	}
}
