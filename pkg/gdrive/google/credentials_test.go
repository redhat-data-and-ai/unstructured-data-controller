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

package google

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"cloud.google.com/go/auth"
	drive "google.golang.org/api/drive/v3"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
)

const (
	testServiceAccountEmail = "crawler@example-project.iam.gserviceaccount.com"
	testUserEmail           = "crawler@example.com"

	// Secret-shaped values, so a test can check that no error quotes them.
	testPrivateKey   = "private-key-under-test"
	testClientSecret = "client-secret-under-test"
	testRefreshToken = "refresh-token-under-test"

	keyType        = "type"
	keyTokenURI    = "token_uri"
	keyClientEmail = "client_email"
	keyPrivateKey  = "private_key"
)

func serviceAccountFields() map[string]string {
	return map[string]string{ //nolint:gosec // G101: placeholder test credentials.
		keyType:        string(option.ServiceAccount),
		keyClientEmail: testServiceAccountEmail,
		keyPrivateKey:  testPrivateKey,
		keyTokenURI:    "https://oauth2.googleapis.com/token",
	}
}

func authorizedUserFields() map[string]string {
	return map[string]string{
		keyType:         string(option.AuthorizedUser),
		"client_id":     "client-id-under-test",
		"client_secret": testClientSecret,
		"refresh_token": testRefreshToken,
	}
}

// withField returns a copy of fields with key set to value.
func withField(fields map[string]string, key, value string) map[string]string {
	changed := maps.Clone(fields)
	changed[key] = value
	return changed
}

// withoutField returns a copy of fields without key.
func withoutField(fields map[string]string, key string) map[string]string {
	changed := maps.Clone(fields)
	delete(changed, key)
	return changed
}

func encode(t *testing.T, fields map[string]string) []byte {
	t.Helper()
	raw, err := json.Marshal(fields)
	if err != nil {
		t.Fatalf("encoding credential: %v", err)
	}
	return raw
}

// requireNoSecretQuoted fails if err repeats a secret field: callers put these
// errors in resource status, which far more people can read than the Secret.
func requireNoSecretQuoted(t *testing.T, err error) {
	t.Helper()
	for _, secret := range []string{testPrivateKey, testClientSecret, testRefreshToken} {
		if strings.Contains(err.Error(), secret) {
			t.Errorf("error %q quotes a secret field", err)
		}
	}
}

func TestParseCredential(t *testing.T) {
	serviceAccount := serviceAccountFields()
	user := authorizedUserFields()

	tests := []struct {
		name    string
		raw     []byte
		want    option.CredentialsType
		wantErr bool
	}{
		{name: "a service account key parses", raw: encode(t, serviceAccount), want: option.ServiceAccount},
		{name: "a user credential parses", raw: encode(t, user), want: option.AuthorizedUser},
		{
			name: "a service account key may name the legacy Google token endpoint",
			raw:  encode(t, withField(serviceAccount, keyTokenURI, "https://accounts.google.com/o/oauth2/token")),
			want: option.ServiceAccount,
		},
		{
			name: "a service account key may leave token_uri out",
			raw:  encode(t, withoutField(serviceAccount, keyTokenURI)),
			want: option.ServiceAccount,
		},
		{
			// The auth library would post a signed assertion to this URL.
			name:    "a service account key naming another token endpoint is refused",
			raw:     encode(t, withField(serviceAccount, keyTokenURI, "https://attacker.example/token")),
			want:    option.ServiceAccount,
			wantErr: true,
		},
		{
			name:    "a user credential is refused where a service account is expected",
			raw:     encode(t, user),
			want:    option.ServiceAccount,
			wantErr: true,
		},
		{
			name:    "a service account key is refused where a user credential is expected",
			raw:     encode(t, serviceAccount),
			want:    option.AuthorizedUser,
			wantErr: true,
		},
		{
			// external_account can make the auth library read local files or
			// call arbitrary URLs.
			name:    "an external_account credential is refused",
			raw:     encode(t, withField(serviceAccount, keyType, "external_account")),
			want:    option.ServiceAccount,
			wantErr: true,
		},
		{
			name:    "a service account key without a private key is refused",
			raw:     encode(t, withoutField(serviceAccount, keyPrivateKey)),
			want:    option.ServiceAccount,
			wantErr: true,
		},
		{
			name:    "a service account key without client_email is refused",
			raw:     encode(t, withoutField(serviceAccount, keyClientEmail)),
			want:    option.ServiceAccount,
			wantErr: true,
		},
		{
			name:    "a user credential without a refresh token is refused",
			raw:     encode(t, withoutField(user, "refresh_token")),
			want:    option.AuthorizedUser,
			wantErr: true,
		},
		{
			name:    "a user credential without a client secret is refused",
			raw:     encode(t, withoutField(user, "client_secret")),
			want:    option.AuthorizedUser,
			wantErr: true,
		},
		{name: "JSON that is not an object is refused", raw: []byte(`["service_account"]`), want: option.ServiceAccount,
			wantErr: true},
		{name: "text that is not JSON is refused", raw: []byte("not json"), want: option.ServiceAccount, wantErr: true},
		{
			name:    "a type the package does not support cannot be requested",
			raw:     encode(t, withField(serviceAccount, keyType, "external_account")),
			want:    option.ExternalAccount,
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			credential, err := ParseCredential(tt.raw, tt.want)
			if tt.wantErr {
				if !errors.Is(err, ErrInvalidCredential) {
					t.Fatalf("error = %v, want one wrapping ErrInvalidCredential", err)
				}
				requireNoSecretQuoted(t, err)
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got := credential.Type(); got != tt.want {
				t.Errorf("Type() = %q, want %q", got, tt.want)
			}
		})
	}
}

// The type and token_uri a refused credential carries are Secret data like any
// other field, so the error names the field without repeating its value.
func TestParseCredentialDoesNotQuoteRefusedValues(t *testing.T) {
	const refusedValue = "value-under-test"

	tests := []struct {
		name      string
		raw       []byte
		wantField string
	}{
		{
			name:      "a foreign type is named but not quoted",
			raw:       encode(t, withField(serviceAccountFields(), keyType, refusedValue)),
			wantField: keyType,
		},
		{
			name: "a foreign token_uri is named but not quoted",
			raw: encode(t, withField(serviceAccountFields(), keyTokenURI,
				"https://attacker.example/token?key="+refusedValue)),
			wantField: keyTokenURI,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ParseCredential(tt.raw, option.ServiceAccount)
			if !errors.Is(err, ErrInvalidCredential) {
				t.Fatalf("error = %v, want one wrapping ErrInvalidCredential", err)
			}
			if !strings.Contains(err.Error(), tt.wantField) {
				t.Errorf("error %q does not name %s", err, tt.wantField)
			}
			if strings.Contains(err.Error(), refusedValue) {
				t.Errorf("error %q quotes the refused value", err)
			}
		})
	}
}

func TestPipelineCredential(t *testing.T) {
	serviceAccountKey := encode(t, serviceAccountFields())
	userCredential := encode(t, authorizedUserFields())

	tests := []struct {
		name     string
		data     map[string][]byte
		wantType option.CredentialsType
		wantErr  error
	}{
		{
			name:     "a service account key on its own is used",
			data:     map[string][]byte{PipelineServiceAccountKey: serviceAccountKey},
			wantType: option.ServiceAccount,
		},
		{
			name:     "a user credential on its own is used",
			data:     map[string][]byte{PipelineWorkspaceUserKey: userCredential},
			wantType: option.AuthorizedUser,
		},
		{
			// No order of preference: which account a crawl acts as must not
			// depend on which key happens to be filled in.
			name: "both keys set is refused",
			data: map[string][]byte{
				PipelineServiceAccountKey: serviceAccountKey,
				PipelineWorkspaceUserKey:  userCredential,
			},
			wantErr: ErrConflictingCredentials,
		},
		{
			name:    "neither key set is refused",
			data:    map[string][]byte{"SOURCE_S3_REGION": []byte("us-east-1")},
			wantErr: ErrNoCredential,
		},
		{name: "a Secret with no data is refused", data: nil, wantErr: ErrNoCredential},
		{
			// Deployment tooling writes optional keys with empty values.
			name: "an empty key counts as unset",
			data: map[string][]byte{
				PipelineServiceAccountKey: {},
				PipelineWorkspaceUserKey:  userCredential,
			},
			wantType: option.AuthorizedUser,
		},
		{
			name: "two empty keys count as none",
			data: map[string][]byte{
				PipelineServiceAccountKey: {},
				PipelineWorkspaceUserKey:  {},
			},
			wantErr: ErrNoCredential,
		},
		{
			name:    "a user credential stored under the service account key is refused",
			data:    map[string][]byte{PipelineServiceAccountKey: userCredential},
			wantErr: ErrInvalidCredential,
		},
		{
			name:    "a service account key stored under the user key is refused",
			data:    map[string][]byte{PipelineWorkspaceUserKey: serviceAccountKey},
			wantErr: ErrInvalidCredential,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			credential, err := PipelineCredential(tt.data)
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("error = %v, want one wrapping %v", err, tt.wantErr)
				}
				requireNoSecretQuoted(t, err)
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got := credential.Type(); got != tt.wantType {
				t.Errorf("Type() = %q, want %q", got, tt.wantType)
			}
		})
	}
}

// An operator fixing a bad Secret needs to know which key to fix.
func TestPipelineCredentialNamesTheKeyItRejects(t *testing.T) {
	data := map[string][]byte{PipelineWorkspaceUserKey: []byte("not json")}

	_, err := PipelineCredential(data)

	if err == nil || !strings.Contains(err.Error(), PipelineWorkspaceUserKey) {
		t.Fatalf("error = %v, want it to name %s", err, PipelineWorkspaceUserKey)
	}
}

// With no JSON the Google libraries fall back to ambient credentials, such as
// the node's metadata server, so an empty credential has to be refused.
func TestNewClientFromCredentialRefusesAnEmptyCredential(t *testing.T) {
	tests := []struct {
		name       string
		credential *Credential
	}{
		{name: "nil", credential: nil},
		{name: "zero value", credential: &Credential{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewClientFromCredential(context.Background(), tt.credential)
			if !errors.Is(err, ErrInvalidCredential) {
				t.Fatalf("error = %v, want one wrapping ErrInvalidCredential", err)
			}
		})
	}
}

// A user's token carries the Drive scope alone, so only a service account gets
// the Cloud Identity service that group lookups use.
func TestNewClientFromCredentialBuildsGroupLookupsOnlyForServiceAccounts(t *testing.T) {
	tests := []struct {
		name       string
		raw        []byte
		credType   option.CredentialsType
		wantGroups bool
	}{
		{name: "service account", raw: encode(t, serviceAccountFields()), credType: option.ServiceAccount, wantGroups: true},
		{name: "user", raw: encode(t, authorizedUserFields()), credType: option.AuthorizedUser, wantGroups: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			credential, err := ParseCredential(tt.raw, tt.credType)
			if err != nil {
				t.Fatalf("parsing credential: %v", err)
			}

			client, err := NewClientFromCredential(context.Background(), credential)
			if err != nil {
				t.Fatalf("building client: %v", err)
			}
			t.Cleanup(client.Close)

			if got := client.cloudIdentityService != nil; got != tt.wantGroups {
				t.Errorf("has Cloud Identity service = %v, want %v", got, tt.wantGroups)
			}
		})
	}
}

// A client without group access must fail a lookup, not dereference nil.
func TestGetGroupMembersFailsWithoutGroupAccess(t *testing.T) {
	client := &Client{}

	_, err := client.GetGroupMembers(context.Background(), "team@example.com")
	if err == nil || !strings.Contains(err.Error(), "group lookup needs a client built from a service account") {
		t.Fatalf("GetGroupMembers() error = %v, want one saying a service account is needed", err)
	}
}

func TestAccountEmailAsksDrive(t *testing.T) {
	tests := []struct {
		name        string
		status      int
		body        string
		want        string
		wantErr     string
		wantAPICode int
	}{
		{
			name:   "Drive reports the address",
			status: http.StatusOK,
			body:   `{"user":{"emailAddress":"` + testUserEmail + `"}}`,
			want:   testUserEmail,
		},
		{
			name:    "Drive reports no address",
			status:  http.StatusOK,
			body:    `{"user":{}}`,
			wantErr: "drive reported no address for this credential",
		},
		{
			name:        "Drive refuses the token",
			status:      http.StatusUnauthorized,
			body:        `{"error":{"code":401,"message":"Invalid Credentials"}}`,
			wantErr:     "failed to read the account address from Drive",
			wantAPICode: http.StatusUnauthorized,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/about" || r.URL.Query().Get("fields") != "user(emailAddress)" {
					t.Errorf("unexpected request %s", r.URL)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tt.status)
				if _, err := w.Write([]byte(tt.body)); err != nil {
					t.Errorf("writing response: %v", err)
				}
			}))
			t.Cleanup(server.Close)

			service, err := drive.NewService(context.Background(),
				option.WithEndpoint(server.URL+"/"), option.WithHTTPClient(server.Client()))
			if err != nil {
				t.Fatalf("building Drive service: %v", err)
			}
			client := &Client{driveService: service}

			got, err := client.AccountEmail(context.Background(), 0)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("AccountEmail() = %q, %v; want an error containing %q", got, err, tt.wantErr)
				}
				var apiErr *googleapi.Error
				if tt.wantAPICode != 0 && (!errors.As(err, &apiErr) || apiErr.Code != tt.wantAPICode) {
					t.Errorf("AccountEmail() error = %v, want it to wrap a Drive %d", err, tt.wantAPICode)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("AccountEmail() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestControllerAccountCredential(t *testing.T) {
	serviceAccountKey := encode(t, serviceAccountFields())
	userCredential := encode(t, authorizedUserFields())

	tests := []struct {
		name     string
		account  ControllerAccount
		data     map[string][]byte
		wantType option.CredentialsType
		wantErr  error
	}{
		{
			name:     "the service account key is read from its key",
			account:  ControllerServiceAccount,
			data:     map[string][]byte{ControllerServiceAccount.SecretKey: serviceAccountKey},
			wantType: option.ServiceAccount,
		},
		{
			name:     "the user credential is read from its key",
			account:  ControllerWorkspaceUser,
			data:     map[string][]byte{ControllerWorkspaceUser.SecretKey: userCredential},
			wantType: option.AuthorizedUser,
		},
		{
			// Deployment tooling writes optional keys with empty values.
			name:    "an empty key counts as missing",
			account: ControllerWorkspaceUser,
			data:    map[string][]byte{ControllerWorkspaceUser.SecretKey: {}},
			wantErr: ErrNoCredential,
		},
		{
			name:    "the other account's key does not count",
			account: ControllerWorkspaceUser,
			data:    map[string][]byte{ControllerServiceAccount.SecretKey: serviceAccountKey},
			wantErr: ErrNoCredential,
		},
		{
			name:    "a service account key under the user key is refused",
			account: ControllerWorkspaceUser,
			data:    map[string][]byte{ControllerWorkspaceUser.SecretKey: serviceAccountKey},
			wantErr: ErrInvalidCredential,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			credential, err := tt.account.Credential(tt.data)
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("error = %v, want one wrapping %v", err, tt.wantErr)
				}
				if !strings.Contains(err.Error(), tt.account.SecretKey) {
					t.Errorf("error %q does not name %s", err, tt.account.SecretKey)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got := credential.Type(); got != tt.wantType {
				t.Errorf("Type() = %q, want %q", got, tt.wantType)
			}
		})
	}
}

func TestIsTokenRejected(t *testing.T) {
	rejected := &auth.Error{
		Body: []byte(`{"error":"invalid_grant","error_description":"Token has been expired or revoked."}`),
	}

	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "invalid_grant from the token endpoint", err: rejected, want: true},
		{
			// How it arrives in practice: inside the HTTP client's and our own wrapping.
			name: "invalid_grant wrapped by the transport and the retry loop",
			err:  fmt.Errorf("AccountEmail: %w", &url.Error{Op: "Get", URL: "https://www.googleapis.com", Err: rejected}),
			want: true,
		},
		{name: "a misconfigured OAuth client", err: &auth.Error{Body: []byte(`{"error":"invalid_client"}`)}, want: false},
		{name: "a token error with no JSON body", err: &auth.Error{Body: []byte("bad gateway")}, want: false},
		{name: "an ordinary error", err: errors.New("connection refused"), want: false},
		{name: "no error", err: nil, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsTokenRejected(tt.err); got != tt.want {
				t.Errorf("IsTokenRejected(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

// End to end through the Google libraries, so the check keeps matching the
// error they actually return when a key or token is refused.
func TestAccountEmailReportsARejectedCredential(t *testing.T) {
	tokenServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		if _, err := w.Write([]byte(`{"error":"invalid_grant","error_description":"Invalid JWT Signature."}`)); err != nil {
			t.Errorf("writing response: %v", err)
		}
	}))
	t.Cleanup(tokenServer.Close)

	signingKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generating key: %v", err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(signingKey)
	if err != nil {
		t.Fatalf("encoding key: %v", err)
	}
	fields := withField(serviceAccountFields(), keyPrivateKey, string(pem.EncodeToMemory(&pem.Block{
		Type: "PRIVATE KEY", Bytes: der,
	})))
	// Built directly because ParseCredential rightly refuses a token endpoint
	// that is not Google's, and this one is the local server above.
	credential := &Credential{
		credentialType: option.ServiceAccount,
		raw:            encode(t, withField(fields, keyTokenURI, tokenServer.URL)),
	}

	client, err := NewClientFromCredential(context.Background(), credential)
	if err != nil {
		t.Fatalf("building client: %v", err)
	}
	t.Cleanup(client.Close)

	if _, err := client.AccountEmail(context.Background(), 0); !IsTokenRejected(err) {
		t.Fatalf("AccountEmail() error = %v, want one IsTokenRejected recognises", err)
	}
}
