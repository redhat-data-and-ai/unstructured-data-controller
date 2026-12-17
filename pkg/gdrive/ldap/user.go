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
	"fmt"
	"strings"

	ldap "github.com/go-ldap/ldap/v3"
)

var (
	ErrNoUserFound = errors.New("no LDAP entries found for user")
	// ErrAmbiguousUser is returned when a lookup matches more than one entry.
	ErrAmbiguousUser = errors.New("more than one LDAP entry matches the user")
)

// parseLDAPEntry extracts configured attribute values from an LDAP entry.
func (l *LDAPConn) parseLDAPEntry(entry *ldap.Entry) map[string]any {
	userData := make(map[string]any)
	for _, attr := range l.attributes {
		if len(entry.GetAttributeValues(attr)) > 0 {
			userData[attr] = entry.GetAttributeValue(attr)
		} else {
			userData[attr] = ""
		}
	}
	return userData
}

// executeSearch runs a search that must identify a single user, returning
// ErrNoUserFound for no match and ErrAmbiguousUser for more than one.
func (l *LDAPConn) executeSearch(_ context.Context, searchRequest *ldap.SearchRequest) (map[string]any, error) {
	conn, err := l.getConn()
	if err != nil {
		return nil, err
	}

	resp, err := conn.Search(searchRequest)
	if err != nil {
		return nil, err
	}

	switch len(resp.Entries) {
	case 0:
		return nil, ErrNoUserFound
	case 1:
		return l.parseLDAPEntry(resp.Entries[0]), nil
	default:
		return nil, ErrAmbiguousUser
	}
}

// GetUserByID retrieves user data from LDAP using a user ID.
// It constructs the user DN from the configured template and performs a base object search.
func (l *LDAPConn) GetUserByID(ctx context.Context, userID string) (map[string]any, error) {
	filter := fmt.Sprintf("(%s)", l.userSearchFilter)

	searchRequest := ldap.NewSearchRequest(
		fmt.Sprintf(l.userDN, ldap.EscapeFilter(userID)),
		ldap.ScopeBaseObject, ldap.NeverDerefAliases, 0, 0, false,
		filter,
		l.attributes,
		nil,
	)

	userData, err := l.executeSearch(ctx, searchRequest)
	// The search base is the user's own DN, so its absence means no such user.
	if ldap.IsErrorWithCode(err, ldap.LDAPResultNoSuchObject) {
		return nil, ErrNoUserFound
	}
	return userData, err
}

// GetUserByEmail retrieves the user whose mail or configured email attribute
// equals email. A missing search base is returned as an error, not as
// ErrNoUserFound, so a misconfigured directory cannot pass for absent users.
func (l *LDAPConn) GetUserByEmail(ctx context.Context, email string) (map[string]any, error) {
	escaped := ldap.EscapeFilter(email)
	emailFilter := fmt.Sprintf("(mail=%s)", escaped)
	if !strings.EqualFold(l.emailAttribute, "mail") {
		// Drive reports whichever address a file was shared with, which may be
		// the primary address or an alias kept in a separate attribute.
		emailFilter = fmt.Sprintf("(|%s(%s=%s))", emailFilter, l.emailAttribute, escaped)
	}
	filter := fmt.Sprintf("(&%s%s)", l.userSearchFilter, emailFilter)

	searchRequest := ldap.NewSearchRequest(
		l.GetBaseUserDN(),
		ldap.ScopeWholeSubtree, ldap.NeverDerefAliases, 0, 0, false,
		filter,
		l.attributes,
		nil,
	)

	return l.executeSearch(ctx, searchRequest)
}
