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
	"net"
	"sync"
	"time"

	ldap "github.com/go-ldap/ldap/v3"
)

const (
	// reconnectBackoff is how long to wait before connecting again after a failure.
	reconnectBackoff = 10 * time.Second
	// credentialBackoff replaces it when the server rejected the bind: every quick
	// retry with bad credentials counts toward the account's lockout threshold.
	credentialBackoff = 10 * time.Minute
)

// Config holds configuration for connecting to an LDAP server.
type Config struct {
	// Server is the LDAP server URL (e.g., "ldap://ldap.example.com:389").
	Server string `yaml:"server" json:"server"`
	// GroupDN is the base DN for group searches.
	GroupDN string `yaml:"groupDN" json:"groupDN"`
	// UserDN is the DN template for user lookups (must contain %s for the user ID).
	UserDN string `yaml:"userDN" json:"userDN"`
	// BaseUserDN is the base DN for user searches.
	BaseUserDN string `yaml:"baseUserDN" json:"baseUserDN"`
	// UserSearchFilter is the LDAP filter for user searches (e.g., "(objectClass=person)").
	UserSearchFilter string `yaml:"userSearchFilter" json:"userSearchFilter"`
	// EmailAttribute is an attribute searched alongside mail when looking a user up
	// by email address, for directories that keep aliases in a separate attribute.
	EmailAttribute string `yaml:"emailAttribute" json:"emailAttribute"`
	// Attributes is the list of LDAP attributes to retrieve.
	Attributes []string `yaml:"attributes" json:"attributes"`

	BindUserName string `yaml:"bindUserName" json:"bindUserName"`
	BindPassword string `yaml:"bindPassword" json:"bindPassword"`
}

// DefaultConfig returns a Config with generic LDAP defaults.
func DefaultConfig() Config {
	return Config{
		UserSearchFilter: "(objectClass=person)",
		EmailAttribute:   "mail",
		Attributes:       []string{"uid", "mail"},
	}
}

// LDAPConnClient abstracts the underlying LDAP connection for testability.
type LDAPConnClient interface {
	IsClosing() bool
	Search(*ldap.SearchRequest) (*ldap.SearchResult, error)
	Bind(username, password string) error
	UnauthenticatedBind(username string) error
	Close() error
}

// LDAPConn manages an LDAP connection and provides query methods.
type LDAPConn struct {
	mu               sync.Mutex
	conn             LDAPConnClient
	userDN           string
	groupDN          string
	baseUserDN       string
	server           string
	userSearchFilter string
	emailAttribute   string
	attributes       []string
	bindUserName     string
	bindPassword     string

	// dial and now are fields so tests can replace them.
	dial func(server string) (LDAPConnClient, error)
	now  func() time.Time
	// retryAfter and lastErr hold back reconnects after a failed attempt.
	retryAfter time.Time
	lastErr    error
}

// Client defines the interface for LDAP operations used by the gdrive package.
type Client interface {
	GetGroupData(ctx context.Context, groupDN string) ([]SyncUser, error)
	GetUserByEmail(ctx context.Context, email string) (map[string]any, error)
	GetUserByID(ctx context.Context, userID string) (map[string]any, error)
}

// InitLDAP initializes a connection to the LDAP server using the provided configuration.
func InitLDAP(config Config) (Client, error) {
	emailAttr := config.EmailAttribute
	if emailAttr == "" {
		emailAttr = "mail"
	}

	l := &LDAPConn{
		server:           config.Server,
		userDN:           config.UserDN,
		groupDN:          config.GroupDN,
		baseUserDN:       config.BaseUserDN,
		userSearchFilter: config.UserSearchFilter,
		emailAttribute:   emailAttr,
		attributes:       config.Attributes,
		bindUserName:     config.BindUserName,
		bindPassword:     config.BindPassword,
		dial:             dialURL,
		now:              time.Now,
	}
	conn, err := l.connect()
	if err != nil {
		return nil, err
	}
	l.conn = conn
	return l, nil
}

// RetryDelay returns how long to wait before connecting again after err, longer
// when the server rejected the bind or reports the account locked, which servers
// such as FreeIPA signal with UnwillingToPerform.
func RetryDelay(err error) time.Duration {
	if ldap.IsErrorAnyOf(err, ldap.LDAPResultInvalidCredentials, ldap.LDAPResultUnwillingToPerform) {
		return credentialBackoff
	}
	return reconnectBackoff
}

func dialURL(server string) (LDAPConnClient, error) {
	conn, err := ldap.DialURL(server, ldap.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}))
	if err != nil {
		return nil, err
	}
	return conn, nil
}

// connect dials the server and binds with the configured credentials, or
// anonymously when none are set.
func (l *LDAPConn) connect() (LDAPConnClient, error) {
	conn, err := l.dial(l.server)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to LDAP server %s: %w", l.server, err)
	}

	if l.bindUserName != "" && l.bindPassword != "" {
		err = conn.Bind(l.bindUserName, l.bindPassword)
	} else {
		err = conn.UnauthenticatedBind("")
	}
	if err != nil {
		return nil, fmt.Errorf("failed to bind LDAP connection: %w", errors.Join(err, conn.Close()))
	}
	return conn, nil
}

// getConn returns the connection, reconnecting if the server closed it. After a
// failed reconnect it fails fast until RetryDelay has passed, rather than
// dialing again for every lookup.
func (l *LDAPConn) getConn() (LDAPConnClient, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.conn != nil && !l.conn.IsClosing() {
		return l.conn, nil
	}
	if l.now().Before(l.retryAfter) {
		return nil, fmt.Errorf("not reconnecting to LDAP until %s: %w",
			l.retryAfter.Format(time.RFC3339), l.lastErr)
	}

	conn, err := l.connect()
	if err != nil {
		l.retryAfter = l.now().Add(RetryDelay(err))
		l.lastErr = err
		return nil, err
	}
	l.conn = conn
	return conn, nil
}

// GetUserDN returns the user DN template.
func (l *LDAPConn) GetUserDN() string {
	return l.userDN
}

// GetGroupDN returns the group DN.
func (l *LDAPConn) GetGroupDN() string {
	return l.groupDN
}

// GetBaseUserDN returns the base user DN.
func (l *LDAPConn) GetBaseUserDN() string {
	return l.baseUserDN
}
