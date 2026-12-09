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
	"slices"
	"strings"
	"testing"
	"time"

	drive "google.golang.org/api/drive/v3"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/cache"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive/google"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive/ldap"
)

// stubGoogle serves fixed Drive permissions and group memberships. Methods the
// tests do not need are left to the nil embedded interface.
type stubGoogle struct {
	google.GoogleClient
	permissions []*drive.Permission
	groups      map[string][]string
	groupErr    error
	groupCalls  int
}

func (s *stubGoogle) GetFilePermissions(context.Context, string, int) ([]*drive.Permission, error) {
	return s.permissions, nil
}

func (s *stubGoogle) GetGroupMembers(_ context.Context, groupEmail string) ([]string, error) {
	s.groupCalls++
	if s.groupErr != nil {
		return nil, s.groupErr
	}
	return s.groups[groupEmail], nil
}

// stubLDAP answers email lookups from a fixed directory: an address in uids
// resolves to that uid, an address in errs fails, anything else is not found.
type stubLDAP struct {
	ldap.Client
	uids    map[string]string
	errs    map[string]error
	lookups []string
}

func (s *stubLDAP) GetUserByEmail(_ context.Context, email string) (map[string]any, error) {
	s.lookups = append(s.lookups, email)
	if err, ok := s.errs[email]; ok {
		return nil, err
	}
	if uid, ok := s.uids[email]; ok {
		return map[string]any{"uid": uid}, nil
	}
	return nil, ldap.ErrNoUserFound
}

// recordingCache is a real in-memory cache that remembers each key's TTL.
type recordingCache struct {
	cache.Cache
	ttls map[string]time.Duration
}

func (r *recordingCache) Set(ctx context.Context, key string, value any, ttl time.Duration) error {
	r.ttls[key] = ttl
	return r.Cache.Set(ctx, key, value, ttl)
}

func newTestClient(t *testing.T, googleClient *stubGoogle, directory *stubLDAP) (*Client, *recordingCache) {
	t.Helper()
	return newTestClientAs(t, googleClient, directory, "")
}

// newTestClientAs is newTestClient for a crawl acting as accountEmail.
func newTestClientAs(
	t *testing.T, googleClient *stubGoogle, directory *stubLDAP, accountEmail string,
) (*Client, *recordingCache) {
	t.Helper()
	config := cache.DefaultConfig()
	inMemory, err := cache.New(&config)
	if err != nil {
		t.Fatalf("cache.New() error = %v", err)
	}
	recorder := &recordingCache{Cache: inMemory, ttls: map[string]time.Duration{}}
	client, err := NewClient(googleClient, googleClient, directory, recorder, accountEmail)
	if err != nil {
		t.Fatalf("NewClient() error = %v", err)
	}
	return client, recorder
}

func userGrant(email, role string) *drive.Permission {
	return &drive.Permission{Type: "user", Role: role, EmailAddress: email, DisplayName: strings.Split(email, "@")[0]}
}

func TestGetFilePermissionsResolvesAddressesThroughLDAP(t *testing.T) {
	directory := map[string]string{
		"jdoe@example.com":                    "jdoe",
		"john@example.com":                    "jdoe", // an alias of jdoe
		"asmith@example.com":                  "asmith",
		"iam.gserviceaccount.com@example.com": "svc-team",
	}

	tests := []struct {
		name         string
		permissions  []*drive.Permission
		groups       map[string][]string
		errs         map[string]error
		want         []Permission
		wantWarning  string
		wantNoLookup bool
	}{
		{
			name:        "a primary address resolves to its uid",
			permissions: []*drive.Permission{userGrant("jdoe@example.com", "reader")},
			want:        []Permission{{Type: "user", Role: "reader", UID: "jdoe"}},
		},
		{
			name:        "an alias resolves to its owner's uid, not to the alias",
			permissions: []*drive.Permission{userGrant("john@example.com", "writer")},
			want:        []Permission{{Type: "user", Role: "writer", UID: "jdoe"}},
		},
		{
			name: "an address outside the directory gets no permission, not its display name",
			// The display name, which an outsider controls, matches a real uid.
			permissions: []*drive.Permission{{
				Type: "user", Role: "reader", EmailAddress: "outsider@other.example", DisplayName: "jdoe",
			}},
			want:        []Permission{},
			wantWarning: "outsider@other.example",
		},
		{
			name:        "an address matching several LDAP users gets no permission",
			permissions: []*drive.Permission{userGrant("shared@example.com", "reader")},
			errs:        map[string]error{"shared@example.com": ldap.ErrAmbiguousUser},
			want:        []Permission{},
			wantWarning: "shared@example.com",
		},
		{
			name:         "a service account is skipped without a lookup",
			permissions:  []*drive.Permission{userGrant("crawler@project.iam.gserviceaccount.com", "reader")},
			want:         []Permission{},
			wantNoLookup: true,
		},
		{
			name:        "an address that only contains the service account domain is looked up",
			permissions: []*drive.Permission{userGrant("iam.gserviceaccount.com@example.com", "reader")},
			want:        []Permission{{Type: "user", Role: "reader", UID: "svc-team"}},
		},
		{
			name:         "a user permission without an address is skipped",
			permissions:  []*drive.Permission{{Type: "user", Role: "reader"}},
			want:         []Permission{},
			wantWarning:  "empty email address",
			wantNoLookup: true,
		},
		{
			name:        "group members resolve through LDAP like direct grants",
			permissions: []*drive.Permission{{Type: "group", Role: "reader", EmailAddress: "team@example.com"}},
			groups: map[string][]string{"team@example.com": {
				"jdoe@example.com",
				"john@example.com",
				"asmith@example.com",
				// An outsider whose local part is a real uid must not become that user.
				"asmith@other.example",
				"nested-team@example.com",
				"robot@project.iam.gserviceaccount.com",
			}},
			want: []Permission{
				{Type: "user", Role: "reader", UID: "jdoe"},
				{Type: "user", Role: "reader", UID: "jdoe"},
				{Type: "user", Role: "reader", UID: "asmith"},
			},
		},
		{
			name:        "domain permissions pass through",
			permissions: []*drive.Permission{{Type: "domain", Role: "reader", Domain: "example.com"}},
			want:        []Permission{{Type: "domain", Role: "reader", Domain: "example.com"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stub := &stubLDAP{uids: directory, errs: tt.errs}
			client, _ := newTestClient(t, &stubGoogle{permissions: tt.permissions, groups: tt.groups}, stub)

			got, warnings, err := client.GetFilePermissions(context.Background(), "file-1", 1)
			if err != nil {
				t.Fatalf("GetFilePermissions() error = %v", err)
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("permissions = %+v, want %+v", got, tt.want)
			}
			if tt.wantWarning == "" && len(warnings) > 0 {
				t.Errorf("warnings = %q, want none", warnings)
			}
			if tt.wantWarning != "" && !slices.ContainsFunc(warnings, func(w string) bool {
				return strings.Contains(w, tt.wantWarning)
			}) {
				t.Errorf("warnings = %q, want one mentioning %q", warnings, tt.wantWarning)
			}
			if tt.wantNoLookup && len(stub.lookups) > 0 {
				t.Errorf("LDAP lookups = %q, want none", stub.lookups)
			}
		})
	}
}

func TestGetFilePermissionsFailsOnAnLDAPErrorAndRetriesNextTime(t *testing.T) {
	serverDown := errors.New("connection reset")

	tests := []struct {
		name        string
		permissions []*drive.Permission
		groups      map[string][]string
	}{
		{
			name:        "a direct grant",
			permissions: []*drive.Permission{userGrant("jdoe@example.com", "reader")},
		},
		{
			name:        "a group member",
			permissions: []*drive.Permission{{Type: "group", Role: "reader", EmailAddress: "team@example.com"}},
			groups:      map[string][]string{"team@example.com": {"jdoe@example.com"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stub := &stubLDAP{
				uids: map[string]string{"jdoe@example.com": "jdoe"},
				errs: map[string]error{"jdoe@example.com": serverDown},
			}
			client, recorder := newTestClient(t, &stubGoogle{permissions: tt.permissions, groups: tt.groups}, stub)

			got, _, err := client.GetFilePermissions(context.Background(), "file-1", 1)
			if !errors.Is(err, serverDown) {
				t.Fatalf("GetFilePermissions() error = %v, want the LDAP error", err)
			}
			if got != nil {
				t.Errorf("permissions = %+v, want none alongside the error", got)
			}
			if _, cached := recorder.ttls["ldap_user_jdoe@example.com"]; cached {
				t.Error("the failed lookup was cached")
			}

			delete(stub.errs, "jdoe@example.com")
			got, _, err = client.GetFilePermissions(context.Background(), "file-1", 1)
			if err != nil {
				t.Fatalf("GetFilePermissions() after recovery error = %v", err)
			}
			if want := []Permission{{Type: "user", Role: "reader", UID: "jdoe"}}; !slices.Equal(got, want) {
				t.Errorf("permissions after recovery = %+v, want %+v", got, want)
			}
		})
	}
}

func TestGetFilePermissionsCachesAnswersButNotForever(t *testing.T) {
	stub := &stubLDAP{uids: map[string]string{"JDoe@Example.com": "jdoe"}}
	permissions := []*drive.Permission{
		userGrant("JDoe@Example.com", "reader"),
		// Addresses compare case-insensitively, so this one is served from the cache.
		userGrant("jdoe@example.com", "writer"),
		userGrant("outsider@other.example", "reader"),
	}
	client, recorder := newTestClient(t, &stubGoogle{permissions: permissions}, stub)

	for range 2 {
		if _, _, err := client.GetFilePermissions(context.Background(), "file-1", 1); err != nil {
			t.Fatalf("GetFilePermissions() error = %v", err)
		}
	}

	if want := []string{"JDoe@Example.com", "outsider@other.example"}; !slices.Equal(stub.lookups, want) {
		t.Errorf("LDAP lookups = %q, want %q, each looked up once", stub.lookups, want)
	}
	if got := recorder.ttls["ldap_user_jdoe@example.com"]; got != cache.NoExpiration {
		t.Errorf("resolved address cached for %v, want no expiry", got)
	}
	if got := recorder.ttls["ldap_user_outsider@other.example"]; got != unresolvedTTL {
		t.Errorf("unresolved address cached for %v, want %v", got, unresolvedTTL)
	}
}

func TestGetFilePermissionsHandlesGroupExpansionFailures(t *testing.T) {
	expandFailed := errors.New("failed to lookup group")

	tests := []struct {
		name        string
		groupEmail  string
		wantErr     bool
		wantWarning string
	}{
		{
			name:       "a group that cannot be expanded fails the file",
			groupEmail: "team@example.com",
			wantErr:    true,
		},
		{
			name:        "a chat space group that cannot be expanded is skipped with a warning",
			groupEmail:  "hangouts-chat-123@example.com",
			wantWarning: "hangouts-chat group skipped",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			googleClient := &stubGoogle{
				permissions: []*drive.Permission{{Type: "group", Role: "reader", EmailAddress: tt.groupEmail}},
				groupErr:    expandFailed,
			}
			client, _ := newTestClient(t, googleClient, &stubLDAP{})

			got, warnings, err := client.GetFilePermissions(context.Background(), "file-1", 1)
			if tt.wantErr {
				if !errors.Is(err, expandFailed) {
					t.Fatalf("GetFilePermissions() error = %v, want the expansion error", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("GetFilePermissions() error = %v", err)
			}
			if len(got) != 0 {
				t.Errorf("permissions = %+v, want none", got)
			}
			if len(warnings) != 1 || !strings.Contains(warnings[0], tt.wantWarning) {
				t.Errorf("warnings = %q, want one mentioning %q", warnings, tt.wantWarning)
			}
		})
	}
}

func TestGetFilePermissionsExpandsEachGroupOnce(t *testing.T) {
	googleClient := &stubGoogle{
		permissions: []*drive.Permission{{Type: "group", Role: "reader", EmailAddress: "team@example.com"}},
		groups:      map[string][]string{"team@example.com": {"jdoe@example.com"}},
	}
	client, _ := newTestClient(t, googleClient, &stubLDAP{uids: map[string]string{"jdoe@example.com": "jdoe"}})

	for range 2 {
		got, _, err := client.GetFilePermissions(context.Background(), "file-1", 1)
		if err != nil {
			t.Fatalf("GetFilePermissions() error = %v", err)
		}
		if want := []Permission{{Type: "user", Role: "reader", UID: "jdoe"}}; !slices.Equal(got, want) {
			t.Errorf("permissions = %+v, want %+v", got, want)
		}
	}
	if googleClient.groupCalls != 1 {
		t.Errorf("group expansions = %d, want 1 with the second served from the cache", googleClient.groupCalls)
	}
}

// failingReadCache stores values but fails every read.
type failingReadCache struct{ cache.Cache }

func (failingReadCache) Get(context.Context, string) (any, error) {
	return nil, errors.New("cache unavailable")
}

func TestGetFilePermissionsTreatsACacheFailureAsAMiss(t *testing.T) {
	googleClient := &stubGoogle{
		permissions: []*drive.Permission{
			userGrant("jdoe@example.com", "reader"),
			{Type: "group", Role: "writer", EmailAddress: "team@example.com"},
		},
		groups: map[string][]string{"team@example.com": {"asmith@example.com"}},
	}
	stub := &stubLDAP{uids: map[string]string{"jdoe@example.com": "jdoe", "asmith@example.com": "asmith"}}
	client, recorder := newTestClient(t, googleClient, stub)
	client.cacheClient = failingReadCache{Cache: recorder}

	for range 2 {
		got, _, err := client.GetFilePermissions(context.Background(), "file-1", 1)
		if err != nil {
			t.Fatalf("GetFilePermissions() error = %v", err)
		}
		want := []Permission{
			{Type: "user", Role: "reader", UID: "jdoe"},
			{Type: "user", Role: "writer", UID: "asmith"},
		}
		if !slices.Equal(got, want) {
			t.Errorf("permissions = %+v, want %+v", got, want)
		}
	}
	if len(stub.lookups) != 4 || googleClient.groupCalls != 2 {
		t.Errorf("LDAP lookups = %d, group expansions = %d, want every read to fall through (4, 2)",
			len(stub.lookups), googleClient.groupCalls)
	}
}

func TestIsServiceAccount(t *testing.T) {
	tests := []struct {
		email string
		want  bool
	}{
		{email: "robot@project.iam.gserviceaccount.com", want: true},
		{email: "Robot@Project.IAM.GServiceAccount.com", want: true},
		{email: "iam.gserviceaccount.com@example.com", want: false},
		{email: "jdoe@example.com", want: false},
		{email: "not-an-address", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.email, func(t *testing.T) {
			if got := isServiceAccount(tt.email); got != tt.want {
				t.Errorf("isServiceAccount(%q) = %v, want %v", tt.email, got, tt.want)
			}
		})
	}
}

func TestGetFilePermissionsRejectsAnLDAPEntryWithoutUID(t *testing.T) {
	stub := &stubLDAP{uids: map[string]string{"jdoe@example.com": ""}}
	permissions := []*drive.Permission{userGrant("jdoe@example.com", "reader")}
	client, _ := newTestClient(t, &stubGoogle{permissions: permissions}, stub)

	_, _, err := client.GetFilePermissions(context.Background(), "file-1", 1)
	if err == nil || !strings.Contains(err.Error(), "ldapConfig.attributes must include uid") {
		t.Fatalf("GetFilePermissions() error = %v, want the missing uid configuration error", err)
	}
}

// The crawl's own account can read every file it crawls, so kept in the ACL it
// would be listed as a reader of the whole corpus. Group members are matched by
// full address, so a member who only shares the account's local part is kept.
func TestGetFilePermissionsLeavesOutTheCrawlersOwnAccount(t *testing.T) {
	const crawler = "crawler@example.com"
	permissions := []*drive.Permission{
		userGrant("alice@example.com", "reader"),
		userGrant(crawler, "reader"),
		userGrant("Crawler@Example.com", "reader"),
		{Type: "group", Role: "reader", EmailAddress: "team@example.com"},
	}
	groups := map[string][]string{
		"team@example.com": {"bob@example.com", crawler, "CRAWLER@EXAMPLE.COM", "crawler@corp.example"},
	}
	directory := map[string]string{
		"alice@example.com":    "alice",
		"bob@example.com":      "bob",
		crawler:                "crawler",
		"Crawler@Example.com":  "crawler",
		"CRAWLER@EXAMPLE.COM":  "crawler",
		"crawler@corp.example": "ccorp",
	}

	tests := []struct {
		name         string
		accountEmail string
		wantUIDs     []string
	}{
		{
			name:         "the account's direct and group entries are dropped in any case",
			accountEmail: crawler,
			wantUIDs:     []string{"alice", "bob", "ccorp"},
		},
		{
			name:         "with no account address every entry is resolved",
			accountEmail: "",
			wantUIDs:     []string{"alice", "crawler", "crawler", "bob", "crawler", "crawler", "ccorp"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			googleClient := &stubGoogle{permissions: permissions, groups: groups}
			ldapDirectory := &stubLDAP{uids: directory}
			client, _ := newTestClientAs(t, googleClient, ldapDirectory, tt.accountEmail)

			got, _, err := client.GetFilePermissions(context.Background(), "file-id", 0)
			if err != nil {
				t.Fatalf("GetFilePermissions() error = %v", err)
			}
			uids := make([]string, 0, len(got))
			for _, permission := range got {
				uids = append(uids, permission.UID)
			}
			if !slices.Equal(uids, tt.wantUIDs) {
				t.Errorf("UIDs = %v, want %v", uids, tt.wantUIDs)
			}
			if tt.accountEmail != "" {
				for _, lookup := range ldapDirectory.lookups {
					if strings.EqualFold(lookup, tt.accountEmail) {
						t.Errorf("looked up the crawl's own account %q in LDAP", lookup)
					}
				}
			}
		})
	}
}
