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

package ldap

import (
	"context"
	"errors"
	"testing"
	"time"

	ldap "github.com/go-ldap/ldap/v3"
)

// fakeConn serves canned search results and records what it was asked.
type fakeConn struct {
	closing   bool
	bindErr   error
	searchErr error
	entries   []*ldap.Entry
	searches  []*ldap.SearchRequest
	binds     int
	closed    bool
}

func (f *fakeConn) IsClosing() bool { return f.closing }

func (f *fakeConn) Search(req *ldap.SearchRequest) (*ldap.SearchResult, error) {
	f.searches = append(f.searches, req)
	if f.searchErr != nil {
		return nil, f.searchErr
	}
	return &ldap.SearchResult{Entries: f.entries}, nil
}

func (f *fakeConn) Bind(_, _ string) error {
	f.binds++
	return f.bindErr
}

func (f *fakeConn) UnauthenticatedBind(_ string) error {
	f.binds++
	return f.bindErr
}

func (f *fakeConn) Close() error {
	f.closed = true
	return nil
}

func entry(uid string) *ldap.Entry {
	return ldap.NewEntry("uid="+uid+",ou=people,dc=example,dc=com", map[string][]string{"uid": {uid}})
}

func newTestConn(conn LDAPConnClient, emailAttribute, userSearchFilter string) *LDAPConn {
	return &LDAPConn{
		conn:             conn,
		baseUserDN:       "ou=people,dc=example,dc=com",
		userDN:           "uid=%s,ou=people,dc=example,dc=com",
		userSearchFilter: userSearchFilter,
		emailAttribute:   emailAttribute,
		attributes:       []string{"uid"},
		now:              time.Now,
	}
}

func TestGetUserByEmailSearchesMailAndTheConfiguredAttribute(t *testing.T) {
	tests := []struct {
		name             string
		emailAttribute   string
		userSearchFilter string
		email            string
		want             string
	}{
		{
			name:             "only mail when mail is the configured attribute",
			emailAttribute:   "mail",
			userSearchFilter: "(objectClass=person)",
			email:            "jdoe@example.com",
			want:             "(&(objectClass=person)(mail=jdoe@example.com))",
		},
		{
			name:             "attribute names compare case-insensitively",
			emailAttribute:   "Mail",
			userSearchFilter: "(objectClass=person)",
			email:            "jdoe@example.com",
			want:             "(&(objectClass=person)(mail=jdoe@example.com))",
		},
		{
			name:             "an alias attribute is searched alongside mail",
			emailAttribute:   "mailAlias",
			userSearchFilter: "(objectClass=person)",
			email:            "john@example.com",
			want:             "(&(objectClass=person)(|(mail=john@example.com)(mailAlias=john@example.com)))",
		},
		{
			name:             "no user filter still yields a valid filter",
			emailAttribute:   "mailAlias",
			userSearchFilter: "",
			email:            "john@example.com",
			want:             "(&(|(mail=john@example.com)(mailAlias=john@example.com)))",
		},
		{
			name:             "filter metacharacters in the address are escaped",
			emailAttribute:   "mail",
			userSearchFilter: "(objectClass=person)",
			email:            "j*doe(x)@example.com",
			want:             `(&(objectClass=person)(mail=j\2adoe\28x\29@example.com))`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn := &fakeConn{entries: []*ldap.Entry{entry("jdoe")}}
			l := newTestConn(conn, tt.emailAttribute, tt.userSearchFilter)

			if _, err := l.GetUserByEmail(context.Background(), tt.email); err != nil {
				t.Fatalf("GetUserByEmail() error = %v", err)
			}
			if len(conn.searches) != 1 {
				t.Fatalf("searches = %d, want 1", len(conn.searches))
			}
			search := conn.searches[0]
			if search.Filter != tt.want {
				t.Errorf("filter = %q, want %q", search.Filter, tt.want)
			}
			if search.BaseDN != "ou=people,dc=example,dc=com" || search.Scope != ldap.ScopeWholeSubtree {
				t.Errorf("search base = %q scope %d, want the user base DN subtree", search.BaseDN, search.Scope)
			}
		})
	}
}

func TestGetUserByEmailIdentifiesExactlyOneUser(t *testing.T) {
	noSuchObject := ldap.NewError(ldap.LDAPResultNoSuchObject, errors.New("no such object"))
	serverDown := ldap.NewError(ldap.ErrorNetwork, errors.New("connection reset"))

	tests := []struct {
		name      string
		entries   []*ldap.Entry
		searchErr error
		wantUID   string
		wantErr   error
	}{
		{
			name:    "one matching entry returns its uid",
			entries: []*ldap.Entry{entry("jdoe")},
			wantUID: "jdoe",
		},
		{
			name:    "no matching entry is not found",
			wantErr: ErrNoUserFound,
		},
		{
			name:    "two matching entries are ambiguous rather than the first one",
			entries: []*ldap.Entry{entry("jdoe"), entry("jsmith")},
			wantErr: ErrAmbiguousUser,
		},
		{
			name:      "a missing search base is an error, not an absent user",
			searchErr: noSuchObject,
			wantErr:   noSuchObject,
		},
		{
			name:      "a server error is returned",
			searchErr: serverDown,
			wantErr:   serverDown,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn := &fakeConn{entries: tt.entries, searchErr: tt.searchErr}
			l := newTestConn(conn, "mail", "(objectClass=person)")

			userData, err := l.GetUserByEmail(context.Background(), "jdoe@example.com")
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("GetUserByEmail() error = %v, want %v", err, tt.wantErr)
			}
			if tt.wantErr != nil {
				return
			}
			if got := userData["uid"]; got != tt.wantUID {
				t.Errorf("uid = %v, want %q", got, tt.wantUID)
			}
		})
	}
}

func TestGetUserByIDTreatsAMissingUserDNAsNoUser(t *testing.T) {
	conn := &fakeConn{searchErr: ldap.NewError(ldap.LDAPResultNoSuchObject, errors.New("no such object"))}
	l := newTestConn(conn, "mail", "objectClass=person")

	if _, err := l.GetUserByID(context.Background(), "jdoe"); !errors.Is(err, ErrNoUserFound) {
		t.Fatalf("GetUserByID() error = %v, want ErrNoUserFound", err)
	}
	if got := conn.searches[0].BaseDN; got != "uid=jdoe,ou=people,dc=example,dc=com" {
		t.Errorf("search base = %q, want the user's own DN", got)
	}
}
