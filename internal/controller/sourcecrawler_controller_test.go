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
	"github.com/stretchr/testify/require"

	operatorv1alpha1 "github.com/redhat-data-and-ai/unstructured-data-controller/api/v1alpha1"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gitlab"
)

// memoryStore is an in-memory permissionStore.
type memoryStore map[string][]byte

func (s memoryStore) Retrieve(_ context.Context, filePath string) ([]byte, error) {
	data, ok := s[filePath]
	if !ok {
		return nil, errors.New("not found")
	}
	return data, nil
}

func (s memoryStore) Store(_ context.Context, filePath string, data []byte) error {
	s[filePath] = data
	return nil
}

func TestSyncAllGitLabPermissions_FailedRefreshKeepsOldFile(t *testing.T) {
	const outputDir = "pipelines/p/stages/crawl/"
	docs := operatorv1alpha1.GitRepo{Name: "docs", Repo: "https://gitlab.example.com/team/docs"}
	wiki := operatorv1alpha1.GitRepo{Name: "wiki", Repo: "https://gitlab.example.com/team/wiki"}
	oldWiki := []byte(`[{"type":"user","role":"developer","uid":"alice"}]`)
	store := memoryStore{outputDir + "permissions/wiki.json": oldWiki}

	fetch := func(_ context.Context, repoURL string) ([]gitlab.Permission, error) {
		if repoURL == wiki.Repo {
			return nil, errors.New("GitLab API returned status 503")
		}
		return []gitlab.Permission{{Type: "user", Role: "developer", UID: "bob"}}, nil
	}

	stored, failures := syncAllGitLabPermissions(context.Background(), fetch,
		[]operatorv1alpha1.GitRepo{docs, wiki}, outputDir, store)

	// docs refreshed and reported as changed.
	require.Len(t, stored, 1)
	assert.Equal(t, outputDir+"permissions/docs.json", stored[0].FilePath)
	assert.NotContains(t, failures, docs.Repo)

	// wiki failed: the failure is returned and its old file is untouched.
	require.Contains(t, failures, wiki.Repo)
	assert.ErrorContains(t, failures[wiki.Repo], "status 503")
	assert.Equal(t, oldWiki, store[outputDir+"permissions/wiki.json"])
}

func TestRecordPermissionFailures(t *testing.T) {
	statuses := []operatorv1alpha1.GitRepoStatus{
		{Repo: "https://gitlab.example.com/team/docs"},
		{Repo: "https://gitlab.example.com/team/wiki", Error: "sync partially failed"},
	}

	recordPermissionFailures(statuses, map[string]error{
		"https://gitlab.example.com/team/wiki": errors.New("fetching GitLab project members: status 503"),
	})

	assert.Empty(t, statuses[0].PermissionsError)
	assert.Equal(t, "fetching GitLab project members: status 503", statuses[1].PermissionsError)
	assert.Equal(t, "sync partially failed", statuses[1].Error, "file-sync error must stay separate")
}

func TestOrphanedPermissionFiles(t *testing.T) {
	const dir = "pipelines/p/stages/crawl/permissions/"
	repos := []operatorv1alpha1.GitRepo{{Name: "docs"}, {Name: "permissions-api"}}

	files := []string{
		dir + "docs.json",         // configured repo: kept
		dir + "removed-repo.json", // repo no longer configured: removed
		"pipelines/p/stages/crawl/permissions-api/README.md",      // another repo's crawled file: kept
		"pipelines/p/stages/crawl/permissions-api/README.md.json", // and its metadata: kept
		dir + "nested/file.json",                                  // not a permission file: kept
	}

	assert.Equal(t, []string{dir + "removed-repo.json"}, orphanedPermissionFiles(files, dir, repos))
}
