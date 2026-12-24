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
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	ldap "github.com/go-ldap/ldap/v3"
)

func TestRetryDelay(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want time.Duration
	}{
		{
			name: "rejected credentials wait out the lockout window",
			err:  ldap.NewError(ldap.LDAPResultInvalidCredentials, errors.New("invalid credentials")),
			want: credentialBackoff,
		},
		{
			name: "a locked account waits out the lockout window",
			err:  ldap.NewError(ldap.LDAPResultUnwillingToPerform, errors.New("too many failed logins")),
			want: credentialBackoff,
		},
		{
			name: "a wrapped credential rejection is still recognised",
			err: fmt.Errorf("failed to bind LDAP connection: %w",
				ldap.NewError(ldap.LDAPResultInvalidCredentials, errors.New("invalid credentials"))),
			want: credentialBackoff,
		},
		{
			name: "a network failure retries soon",
			err:  ldap.NewError(ldap.ErrorNetwork, errors.New("connection refused")),
			want: reconnectBackoff,
		},
		{
			name: "an unclassified error retries soon",
			err:  errors.New("boom"),
			want: reconnectBackoff,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := RetryDelay(tt.err); got != tt.want {
				t.Errorf("RetryDelay() = %v, want %v", got, tt.want)
			}
		})
	}
}

// fakeClock is a settable time source.
type fakeClock struct{ now time.Time }

func (c *fakeClock) Now() time.Time { return c.now }

func newReconnectingConn(dial func(string) (LDAPConnClient, error), clock *fakeClock) *LDAPConn {
	return &LDAPConn{
		conn:         &fakeConn{closing: true},
		server:       "ldaps://ldap.example.com",
		bindUserName: "uid=reader,dc=example,dc=com",
		bindPassword: "secret",
		dial:         dial,
		now:          clock.Now,
	}
}

func TestGetConnReusesAnOpenConnection(t *testing.T) {
	open := &fakeConn{}
	l := &LDAPConn{
		conn: open,
		dial: func(string) (LDAPConnClient, error) {
			t.Fatal("dialed although the connection is open")
			return nil, nil
		},
	}

	conn, err := l.getConn()
	if err != nil {
		t.Fatalf("getConn() error = %v", err)
	}
	if conn != open {
		t.Error("getConn() did not return the open connection")
	}
}

func TestGetConnReplacesAClosedConnection(t *testing.T) {
	clock := &fakeClock{now: time.Now()}
	fresh := &fakeConn{}
	l := newReconnectingConn(func(string) (LDAPConnClient, error) { return fresh, nil }, clock)

	conn, err := l.getConn()
	if err != nil {
		t.Fatalf("getConn() error = %v", err)
	}
	if conn != fresh || l.conn != fresh {
		t.Error("getConn() did not switch to the new connection")
	}
	if fresh.binds != 1 {
		t.Errorf("binds = %d, want 1", fresh.binds)
	}
}

func TestGetConnBacksOffAfterAFailedReconnect(t *testing.T) {
	rejected := ldap.NewError(ldap.LDAPResultInvalidCredentials, errors.New("invalid credentials"))

	tests := []struct {
		name string
		// dial is what each reconnect attempt gets back.
		dial    func() (LDAPConnClient, error)
		backoff time.Duration
	}{
		{
			name: "an unreachable server is retried after the reconnect backoff",
			dial: func() (LDAPConnClient, error) {
				return nil, ldap.NewError(ldap.ErrorNetwork, errors.New("connection refused"))
			},
			backoff: reconnectBackoff,
		},
		{
			name:    "rejected credentials are retried only after the credential backoff",
			dial:    func() (LDAPConnClient, error) { return &fakeConn{bindErr: rejected}, nil },
			backoff: credentialBackoff,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clock := &fakeClock{now: time.Now()}
			dials := 0
			l := newReconnectingConn(func(string) (LDAPConnClient, error) {
				dials++
				return tt.dial()
			}, clock)

			if _, err := l.getConn(); err == nil {
				t.Fatal("getConn() succeeded, want the reconnect error")
			}

			clock.now = clock.now.Add(tt.backoff - time.Second)
			_, err := l.getConn()
			if err == nil || !strings.Contains(err.Error(), "not reconnecting to LDAP") {
				t.Fatalf("getConn() inside the backoff error = %v, want it held back", err)
			}
			if dials != 1 {
				t.Fatalf("dials inside the backoff = %d, want 1", dials)
			}

			clock.now = clock.now.Add(time.Second)
			if _, err := l.getConn(); err == nil {
				t.Fatal("getConn() after the backoff succeeded, want the reconnect error again")
			}
			if dials != 2 {
				t.Errorf("dials after the backoff = %d, want 2", dials)
			}
		})
	}
}

func TestConnectClosesAConnectionWhoseBindFailed(t *testing.T) {
	rejected := &fakeConn{bindErr: ldap.NewError(ldap.LDAPResultInvalidCredentials, errors.New("invalid credentials"))}
	l := &LDAPConn{
		server:       "ldaps://ldap.example.com",
		bindUserName: "uid=reader,dc=example,dc=com",
		bindPassword: "wrong",
		dial:         func(string) (LDAPConnClient, error) { return rejected, nil },
	}

	_, err := l.connect()
	if !ldap.IsErrorWithCode(err, ldap.LDAPResultInvalidCredentials) {
		t.Fatalf("connect() error = %v, want the bind rejection", err)
	}
	if !rejected.closed {
		t.Error("the connection whose bind failed was left open")
	}
}
