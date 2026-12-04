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

package gdrive

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"

	drive "google.golang.org/api/drive/v3"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/cache"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/cache/inmemory"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive/ldap"
)

const (
	crawlerAccount = "crawler@example.com"
	teamGroup      = "team@example.com"
	roleReader     = "reader"
)

// stubGoogle serves fixed file permissions and group members.
type stubGoogle struct {
	permissions  []*drive.Permission
	groupMembers map[string][]string
}

func (s *stubGoogle) GetFilePermissions(context.Context, string, int) ([]*drive.Permission, error) {
	return s.permissions, nil
}

func (s *stubGoogle) GetGroupMembers(_ context.Context, groupEmail string) ([]string, error) {
	members, ok := s.groupMembers[groupEmail]
	if !ok {
		return nil, errors.New("unknown group")
	}
	return members, nil
}

func (*stubGoogle) ListFolderContents(context.Context, string, int) ([]*drive.File, error) {
	return nil, errors.New("not used")
}

func (*stubGoogle) GetFileMetadata(context.Context, string, int) (*drive.File, error) {
	return nil, errors.New("not used")
}

func (*stubGoogle) IsFolderAccessible(context.Context, string) bool { return false }

func (*stubGoogle) DownloadFile(context.Context, string, int) (io.ReadCloser, error) {
	return nil, errors.New("not used")
}

func (*stubGoogle) Close() {}

// stubLDAP resolves an address to the part before the "@", which is how uids look.
type stubLDAP struct{}

func (stubLDAP) GetGroupData(context.Context, string) ([]ldap.SyncUser, error) {
	return nil, errors.New("not used")
}

func (stubLDAP) GetUserByEmail(_ context.Context, email string) (map[string]any, error) {
	uid, _, _ := strings.Cut(email, "@")
	return map[string]any{"uid": uid}, nil
}

func (stubLDAP) GetUserByID(context.Context, string) (map[string]any, error) {
	return nil, errors.New("not used")
}

func newMemoryCache(t *testing.T) cache.Cache {
	t.Helper()
	memoryCache, err := cache.New(&cache.Config{
		Driver:   cache.DriverMemory,
		InMemory: &inmemory.Config{DefaultExpiration: -1, CleanupInterval: -1},
	})
	if err != nil {
		t.Fatalf("creating cache: %v", err)
	}
	return memoryCache
}

// The crawl's own account can read every file it crawls, so kept in the ACL it
// would be listed as a reader of the whole corpus.
func TestGetFilePermissionsLeavesOutTheCrawlersOwnAccount(t *testing.T) {
	permissions := []*drive.Permission{
		{Type: "user", Role: roleReader, EmailAddress: "alice@example.com"},
		{Type: "user", Role: roleReader, EmailAddress: crawlerAccount},
		{Type: "user", Role: roleReader, EmailAddress: "Crawler@Example.com"},
		{Type: "user", Role: "writer", EmailAddress: "other@project.iam.gserviceaccount.com"},
		{Type: "group", Role: roleReader, EmailAddress: teamGroup},
		{Type: "domain", Role: roleReader, Domain: "example.com"},
	}
	// Group members arrive as the part of their address before the "@".
	groupMembers := map[string][]string{teamGroup: {"bob", "crawler", "CRAWLER"}}

	tests := []struct {
		name         string
		accountEmail string
		wantUserUIDs []string
	}{
		{
			name:         "the account's direct and group entries are dropped in any case",
			accountEmail: crawlerAccount,
			wantUserUIDs: []string{"alice", "bob"},
		},
		{
			// Unknown means nothing is dropped on a guess. Other service
			// accounts are still dropped, as before.
			name:         "with no account address every user entry is kept",
			accountEmail: "",
			wantUserUIDs: []string{"alice", "crawler", "Crawler", "bob", "crawler", "CRAWLER"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, err := NewClient(
				&stubGoogle{permissions: permissions},
				&stubGoogle{groupMembers: groupMembers},
				stubLDAP{},
				newMemoryCache(t),
				tt.accountEmail,
			)
			if err != nil {
				t.Fatalf("creating client: %v", err)
			}

			got, warnings, err := client.GetFilePermissions(context.Background(), "file-id", 0)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(warnings) != 0 {
				t.Errorf("unexpected warnings: %v", warnings)
			}

			var userUIDs []string
			domains := 0
			for _, permission := range got {
				switch permission.Type {
				case "user":
					userUIDs = append(userUIDs, permission.UID)
				case "domain":
					domains++
				default:
					t.Errorf("unexpected permission type %q", permission.Type)
				}
			}
			if !slices.Equal(userUIDs, tt.wantUserUIDs) {
				t.Errorf("user UIDs = %v, want %v", userUIDs, tt.wantUserUIDs)
			}
			if domains != 1 {
				t.Errorf("domain permissions = %d, want 1", domains)
			}
		})
	}
}
