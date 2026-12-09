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

package gitlab

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
)

// writeJSON encodes v as the response body. Like writeBody, it reports failures
// with t.Errorf, which is safe in a handler goroutine; t.Fatalf is not.
func writeJSON(t *testing.T, w http.ResponseWriter, v any) {
	t.Helper()
	if err := json.NewEncoder(w).Encode(v); err != nil {
		t.Errorf("failed to encode JSON response: %v", err)
	}
}

// writeBody writes a raw response body with the given status code.
func writeBody(t *testing.T, w http.ResponseWriter, status int, body string) {
	t.Helper()
	w.WriteHeader(status)
	if _, err := io.WriteString(w, body); err != nil {
		t.Errorf("failed to write response: %v", err)
	}
}

func TestGetProjectMembers(t *testing.T) {
	tests := []struct {
		name           string
		handler        http.HandlerFunc
		repoURL        string
		wantCount      int
		wantErr        bool
		wantErrContain string
		checkPerms     func(t *testing.T, perms []Permission)
	}{
		{
			name: "keeps only members who can read the repository",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				members := []gitlabMember{
					{ID: 1, Username: "minimal-user", State: "active", AccessLevel: 5},
					{ID: 2, Username: "guest-user", State: "active", AccessLevel: 10},
					{ID: 3, Username: "planner-user", State: "active", AccessLevel: 15},
					{ID: 4, Username: "reporter-user", State: "active", AccessLevel: 20},
					{ID: 5, Username: "dev-user", State: "active", AccessLevel: 30, Email: "dev@example.com"},
					{ID: 6, Username: "maintainer-user", State: "active", AccessLevel: 40},
					{ID: 7, Username: "owner-user", State: "active", AccessLevel: 50},
				}
				writeJSON(t, w, members)
			},
			repoURL:   "https://gitlab.com/group/project",
			wantCount: 4,
			checkPerms: func(t *testing.T, perms []Permission) {
				t.Helper()
				expectedRoles := map[string]string{
					"reporter-user":   "reporter",
					"dev-user":        "developer",
					"maintainer-user": "maintainer",
					"owner-user":      "owner",
				}
				for _, p := range perms {
					if p.Type != "user" {
						t.Errorf("permission for %s has type %q, want \"user\"", p.UID, p.Type)
					}
					expectedRole, ok := expectedRoles[p.UID]
					if !ok {
						t.Errorf("unexpected member %q in results", p.UID)
						continue
					}
					if p.Role != expectedRole {
						t.Errorf("member %q has role %q, want %q", p.UID, p.Role, expectedRole)
					}
				}
				for _, p := range perms {
					if p.UID == "dev-user" && p.Email != "dev@example.com" {
						t.Errorf("dev-user email = %q, want \"dev@example.com\"", p.Email)
					}
				}
			},
		},
		{
			name: "filters out inactive members",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				members := []gitlabMember{
					{ID: 1, Username: "active-dev", State: "active", AccessLevel: 30},
					{ID: 2, Username: "blocked-dev", State: "blocked", AccessLevel: 30},
					{ID: 3, Username: "deactivated-dev", State: "deactivated", AccessLevel: 40},
				}
				writeJSON(t, w, members)
			},
			repoURL:   "https://gitlab.com/group/project",
			wantCount: 1,
			checkPerms: func(t *testing.T, perms []Permission) {
				t.Helper()
				if perms[0].UID != "active-dev" {
					t.Errorf("expected only active-dev, got %q", perms[0].UID)
				}
			},
		},
		{
			name: "handles pagination via X-Next-Page header",
			handler: func() http.HandlerFunc {
				callCount := 0
				return func(w http.ResponseWriter, _ *http.Request) {
					callCount++
					switch callCount {
					case 1:
						w.Header().Set("X-Next-Page", "2")
						writeJSON(t, w, []gitlabMember{
							{ID: 1, Username: "user-page1", State: "active", AccessLevel: 30},
						})
					case 2:
						writeJSON(t, w, []gitlabMember{
							{ID: 2, Username: "user-page2", State: "active", AccessLevel: 40},
						})
					default:
						t.Error("unexpected third API call during pagination")
						writeJSON(t, w, []gitlabMember{})
					}
				}
			}(),
			repoURL:   "https://gitlab.com/group/project",
			wantCount: 2,
		},
		{
			name: "keeps paging past a full page when X-Next-Page is missing",
			handler: func(w http.ResponseWriter, r *http.Request) {
				switch page := r.URL.Query().Get("page"); page {
				case "1":
					writeJSON(t, w, fullPageOfMembers(1))
				case "2":
					writeJSON(t, w, []gitlabMember{
						{ID: 101, Username: "last-member", State: "active", AccessLevel: 30},
					})
				default:
					t.Errorf("unexpected request for page %q", page)
					writeJSON(t, w, []gitlabMember{})
				}
			},
			repoURL:   "https://gitlab.com/group/project",
			wantCount: membersPerPage + 1,
		},
		{
			name: "leaves out members whose membership is not active",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				writeJSON(t, w, []gitlabMember{
					{ID: 1, Username: "alice", State: "active", MembershipState: "active", AccessLevel: 30},
					{ID: 2, Username: "pending-user", State: "active", MembershipState: "awaiting", AccessLevel: 30},
					{ID: 3, Username: "older-gitlab-user", State: "active", AccessLevel: 30}, // field absent
				})
			},
			repoURL:   "https://gitlab.com/group/project",
			wantCount: 2,
			checkPerms: func(t *testing.T, perms []Permission) {
				t.Helper()
				got := make([]string, 0, len(perms))
				for _, p := range perms {
					got = append(got, p.UID)
				}
				if !slices.Equal(got, []string{"alice", "older-gitlab-user"}) {
					t.Errorf("members = %v, want [alice older-gitlab-user]", got)
				}
			},
		},
		{
			name: "returns empty list for project with no members",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				writeJSON(t, w, []gitlabMember{})
			},
			repoURL:   "https://gitlab.com/group/project",
			wantCount: 0,
		},
		{
			name: "returns error on 403 forbidden",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				writeBody(t, w, http.StatusForbidden, `{"message":"403 Forbidden"}`)
			},
			repoURL:        "https://gitlab.com/group/project",
			wantErr:        true,
			wantErrContain: "status 403",
		},
		{
			name: "returns error on 404 not found",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				writeBody(t, w, http.StatusNotFound, `{"message":"404 Project Not Found"}`)
			},
			repoURL:        "https://gitlab.com/group/project",
			wantErr:        true,
			wantErrContain: "status 404",
		},
		{
			name: "returns error on invalid JSON response",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				writeBody(t, w, http.StatusOK, `not json`)
			},
			repoURL:        "https://gitlab.com/group/project",
			wantErr:        true,
			wantErrContain: "failed to parse",
		},
		{
			name:           "returns error for invalid repo URL",
			handler:        func(_ http.ResponseWriter, _ *http.Request) {},
			repoURL:        "https://gitlab.com/",
			wantErr:        true,
			wantErrContain: "could not extract project path",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(tt.handler)
			defer server.Close()

			client := NewClient(server.URL, "test-token")
			ctx := context.Background()

			perms, err := client.GetProjectMembers(ctx, tt.repoURL)

			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error containing %q, got nil", tt.wantErrContain)
				}
				if tt.wantErrContain != "" && !strings.Contains(err.Error(), tt.wantErrContain) {
					t.Errorf("error %q does not contain %q", err.Error(), tt.wantErrContain)
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if len(perms) != tt.wantCount {
				t.Errorf("got %d permissions, want %d", len(perms), tt.wantCount)
			}

			if tt.checkPerms != nil {
				tt.checkPerms(t, perms)
			}
		})
	}
}

func TestGetProjectMembers_SendsAuthHeader(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token := r.Header.Get("PRIVATE-TOKEN")
		if token != "my-secret-token" {
			t.Errorf("PRIVATE-TOKEN header = %q, want \"my-secret-token\"", token)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		writeJSON(t, w, []gitlabMember{})
	}))
	defer server.Close()

	client := NewClient(server.URL, "my-secret-token")
	_, err := client.GetProjectMembers(context.Background(), "https://gitlab.com/g/p")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

// fullPageOfMembers returns one full page of active developers, numbered from firstID.
func fullPageOfMembers(firstID int) []gitlabMember {
	members := make([]gitlabMember, membersPerPage)
	for i := range members {
		id := firstID + i
		members[i] = gitlabMember{ID: id, Username: fmt.Sprintf("user-%d", id), State: "active", AccessLevel: 30}
	}
	return members
}

func TestGetProjectMembers_StopsAfterMaxPages(t *testing.T) {
	defer func(previous int) { maxMemberPages = previous }(maxMemberPages)
	maxMemberPages = 3

	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		writeJSON(t, w, fullPageOfMembers(1)) // never a short page
	}))
	defer server.Close()

	_, err := NewClient(server.URL, "token").GetProjectMembers(context.Background(), "https://gitlab.com/g/p")
	if err == nil || !strings.Contains(err.Error(), "more than 3 pages") {
		t.Fatalf("error = %v, want one about more than 3 pages", err)
	}
	if got := requests.Load(); got != 3 {
		t.Errorf("made %d requests, want 3", got)
	}
}

// closeFailingBody is a response body whose Close fails.
type closeFailingBody struct{ io.Reader }

func (closeFailingBody) Close() error { return errors.New("close failed") }

// closeFailingTransport answers every request with an empty member list in a closeFailingBody.
type closeFailingTransport struct{}

func (closeFailingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{},
		Body:       closeFailingBody{strings.NewReader("[]")},
	}, nil
}

func TestGetProjectMembers_ReportsBodyCloseError(t *testing.T) {
	client := NewClient("https://gitlab.example.com", "token")
	client.httpClient.Transport = closeFailingTransport{}

	_, err := client.GetProjectMembers(context.Background(), "https://gitlab.example.com/g/p")
	if err == nil || !strings.Contains(err.Error(), "close failed") {
		t.Fatalf("error = %v, want the body close failure", err)
	}
}

func TestGetProjectMembersForRepo_UsesEachRepoHost(t *testing.T) {
	serve := func(username string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(t, w, []gitlabMember{{ID: 1, Username: username, State: "active", AccessLevel: 30}})
		}))
	}
	hostA, hostB := serve("member-of-a"), serve("member-of-b")
	defer hostA.Close()
	defer hostB.Close()

	// Same project path on two instances: each must be answered by its own host.
	for _, tt := range []struct{ repoURL, want string }{
		{hostA.URL + "/team/docs", "member-of-a"},
		{hostB.URL + "/team/docs", "member-of-b"},
	} {
		perms, err := GetProjectMembersForRepo(context.Background(), "token", tt.repoURL)
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", tt.repoURL, err)
		}
		if len(perms) != 1 || perms[0].UID != tt.want {
			t.Errorf("%s: got %+v, want one member %q", tt.repoURL, perms, tt.want)
		}
	}
}

func TestGetProjectMembers_DoesNotFollowRedirects(t *testing.T) {
	var targetHits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		targetHits.Add(1)
		writeJSON(t, w, []gitlabMember{})
	}))
	defer target.Close()

	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+r.URL.RequestURI(), http.StatusFound)
	}))
	defer origin.Close()

	client := NewClient(origin.URL, "my-secret-token")
	_, err := client.GetProjectMembers(context.Background(), "https://gitlab.com/g/p")
	if !errors.Is(err, errRedirect) {
		t.Fatalf("error = %v, want errRedirect", err)
	}
	if hits := targetHits.Load(); hits != 0 {
		t.Errorf("redirect target received %d requests, want 0", hits)
	}
}

func TestAccessLevelToRole(t *testing.T) {
	tests := []struct {
		level    int
		wantRole string
		wantOK   bool
	}{
		{5, "", false},  // Minimal Access
		{10, "", false}, // Guest
		{15, "", false}, // Planner
		{20, "reporter", true},
		{25, "", false}, // unrecognised levels fail closed
		{30, "developer", true},
		{40, "maintainer", true},
		{50, "owner", true},
		{60, "", false},
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("level_%d", tt.level), func(t *testing.T) {
			role, ok := accessLevelToRole(tt.level)
			if role != tt.wantRole || ok != tt.wantOK {
				t.Errorf("accessLevelToRole(%d) = (%q, %v), want (%q, %v)",
					tt.level, role, ok, tt.wantRole, tt.wantOK)
			}
		})
	}
}
