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
	"encoding/json"
	"errors"
	"fmt"

	"cloud.google.com/go/auth"
	"google.golang.org/api/option"
)

// CredentialType is the "type" field of a Google credential JSON.
type CredentialType string

const (
	// ServiceAccount is a GCP service account key.
	ServiceAccount CredentialType = "service_account"
	// AuthorizedUser is a Google user's OAuth client and refresh token, as an
	// installed-app OAuth flow writes them.
	AuthorizedUser CredentialType = "authorized_user"
)

// Keys a pipeline Secret may hold its Google Drive credential under.
const (
	PipelineServiceAccountKey = "SOURCE_GOOGLE_DRIVE_SERVICE_ACCOUNT_JSON"
	PipelineWorkspaceUserKey  = "SOURCE_GOOGLE_DRIVE_WORKSPACE_USER_JSON"
)

var (
	// ErrInvalidCredential means credential JSON is malformed, declares another
	// type, lacks a field its type needs, or names a foreign token endpoint.
	ErrInvalidCredential = errors.New("invalid Google credential")
	// ErrNoCredential means a Secret holds no Google Drive credential.
	ErrNoCredential = errors.New("no Google Drive credential")
	// ErrConflictingCredentials means a Secret holds both kinds of Google Drive
	// credential, so which account a crawl acts as would be ambiguous.
	ErrConflictingCredentials = errors.New("conflicting Google Drive credentials")
)

// googleTokenURIs are the token endpoints a service account key may name. The
// auth library posts a signed assertion to whatever token_uri says.
var googleTokenURIs = map[string]bool{
	"":                                    true,
	"https://oauth2.googleapis.com/token": true,
	"https://accounts.google.com/o/oauth2/token": true,
}

// Credential is Google credential JSON whose type and required fields have
// been checked. Obtain one from ParseCredential, PipelineCredential or
// ControllerAccount.Credential.
type Credential struct {
	credentialType CredentialType
	raw            []byte
}

// Type reports which kind of credential this is.
func (c *Credential) Type() CredentialType {
	return c.credentialType
}

// clientOptionType is google.golang.org/api's name for the credential's type.
func (c *Credential) clientOptionType() option.CredentialsType {
	if c.credentialType == AuthorizedUser {
		return option.AuthorizedUser
	}
	return option.ServiceAccount
}

// credentialFields are the parts of a credential JSON that ParseCredential checks.
type credentialFields struct {
	Type         string `json:"type"`
	ClientEmail  string `json:"client_email"`
	PrivateKey   string `json:"private_key"`
	TokenURI     string `json:"token_uri"`
	ClientID     string `json:"client_id"`
	ClientSecret string `json:"client_secret"`
	RefreshToken string `json:"refresh_token"`
}

// ParseCredential checks that raw is credential JSON of type want and carries
// the fields that type needs. Errors wrap ErrInvalidCredential and never quote
// a value from raw, because callers put them in resource status.
func ParseCredential(raw []byte, want CredentialType) (*Credential, error) {
	if want != ServiceAccount && want != AuthorizedUser {
		return nil, fmt.Errorf("%w: type %q is not supported", ErrInvalidCredential, want)
	}
	var fields credentialFields
	// The decoder's own message can quote a value, so it is not wrapped.
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, fmt.Errorf("%w: not a JSON object", ErrInvalidCredential)
	}
	if CredentialType(fields.Type) != want {
		return nil, fmt.Errorf("%w: type must be %q", ErrInvalidCredential, want)
	}
	if err := fields.checkRequired(want); err != nil {
		return nil, err
	}
	return &Credential{credentialType: want, raw: raw}, nil
}

// checkRequired reports the first field the credential's type needs but lacks.
func (f *credentialFields) checkRequired(want CredentialType) error {
	switch want {
	case ServiceAccount:
		if f.ClientEmail == "" || f.PrivateKey == "" {
			return fmt.Errorf("%w: a service account key needs client_email and private_key", ErrInvalidCredential)
		}
		if !googleTokenURIs[f.TokenURI] {
			return fmt.Errorf("%w: token_uri is not a Google token endpoint", ErrInvalidCredential)
		}
	case AuthorizedUser:
		if f.ClientID == "" || f.ClientSecret == "" || f.RefreshToken == "" {
			return fmt.Errorf("%w: an authorized_user credential needs client_id, client_secret and refresh_token",
				ErrInvalidCredential)
		}
	default:
		return fmt.Errorf("%w: type %q is not supported", ErrInvalidCredential, want)
	}
	return nil
}

// PipelineCredential returns the Google Drive credential a pipeline Secret
// holds. Exactly one of PipelineServiceAccountKey and PipelineWorkspaceUserKey
// must be set, and an empty value counts as unset, so the account a crawl acts
// as never depends on an order of preference between them.
func PipelineCredential(secretData map[string][]byte) (*Credential, error) {
	serviceAccountJSON := secretData[PipelineServiceAccountKey]
	workspaceUserJSON := secretData[PipelineWorkspaceUserKey]
	switch {
	case len(serviceAccountJSON) > 0 && len(workspaceUserJSON) > 0:
		return nil, fmt.Errorf("%w: set only one of %s and %s",
			ErrConflictingCredentials, PipelineServiceAccountKey, PipelineWorkspaceUserKey)
	case len(serviceAccountJSON) > 0:
		return parseSecretKey(serviceAccountJSON, ServiceAccount, PipelineServiceAccountKey)
	case len(workspaceUserJSON) > 0:
		return parseSecretKey(workspaceUserJSON, AuthorizedUser, PipelineWorkspaceUserKey)
	default:
		return nil, fmt.Errorf("%w: set %s or %s",
			ErrNoCredential, PipelineServiceAccountKey, PipelineWorkspaceUserKey)
	}
}

// parseSecretKey parses the credential stored under key, naming the key on failure.
func parseSecretKey(raw []byte, want CredentialType, key string) (*Credential, error) {
	credential, err := ParseCredential(raw, want)
	if err != nil {
		return nil, fmt.Errorf("key %s: %w", key, err)
	}
	return credential, nil
}

// ControllerAccount is a kind of controller-level Google account: the
// controller Secret key its credential is stored under, and the type that
// credential must be.
type ControllerAccount struct {
	SecretKey      string
	CredentialType CredentialType
}

var (
	// ControllerServiceAccount is a GCP service account declared in ControllerConfig.
	ControllerServiceAccount = ControllerAccount{
		SecretKey:      "GOOGLE_DRIVE_SERVICE_ACCOUNT_JSON",
		CredentialType: ServiceAccount,
	}
	// ControllerWorkspaceUser is a Google Workspace user declared in ControllerConfig.
	ControllerWorkspaceUser = ControllerAccount{
		SecretKey:      "GOOGLE_DRIVE_WORKSPACE_USER_JSON",
		CredentialType: AuthorizedUser,
	}
)

// Credential returns the account's credential from the controller Secret's
// data. A missing or empty key wraps ErrNoCredential.
func (a ControllerAccount) Credential(secretData map[string][]byte) (*Credential, error) {
	raw := secretData[a.SecretKey]
	if len(raw) == 0 {
		return nil, fmt.Errorf("%w: set %s", ErrNoCredential, a.SecretKey)
	}
	return parseSecretKey(raw, a.CredentialType, a.SecretKey)
}

// IsTokenRejected reports whether err is Google refusing the credential itself,
// OAuth's invalid_grant: a revoked, expired or unused refresh token, a deleted
// key, or an account that no longer exists. Retrying cannot fix it; minting a
// new credential can.
func IsTokenRejected(err error) bool {
	var authErr *auth.Error
	if !errors.As(err, &authErr) {
		return false
	}
	var response struct {
		Error string `json:"error"`
	}
	if decodeErr := json.Unmarshal(authErr.Body, &response); decodeErr != nil {
		return false
	}
	return response.Error == "invalid_grant"
}
