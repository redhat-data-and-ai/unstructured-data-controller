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

package v1alpha1

import "testing"

// The schema defaults credentialsFrom, but objects built in Go skip the API
// server, so an unset field has to read the same way the default would.
func TestGoogleDriveConfigCredentialsSource(t *testing.T) {
	workspaceUser := CredentialsFromControllerWorkspaceUser

	tests := []struct {
		name   string
		config *GoogleDriveConfig
		want   GoogleDriveCredentialsSource
	}{
		{name: "a nil config reads as pipelineSecret", config: nil, want: CredentialsFromPipelineSecret},
		{name: "an unset field reads as pipelineSecret", config: &GoogleDriveConfig{}, want: CredentialsFromPipelineSecret},
		{
			name:   "a set field is returned as is",
			config: &GoogleDriveConfig{CredentialsFrom: &workspaceUser},
			want:   CredentialsFromControllerWorkspaceUser,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.config.CredentialsSource(); got != tt.want {
				t.Errorf("CredentialsSource() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestGoogleDriveCredentialsSourceDescribesItsControllerAccount(t *testing.T) {
	serviceAccount := &GoogleDriveAccount{Email: "crawler@project.iam.gserviceaccount.com"}
	workspaceUser := &GoogleDriveAccount{Email: "crawler@example.com"}
	config := &GoogleDriveControllerConfig{ServiceAccount: serviceAccount, WorkspaceUser: workspaceUser}

	tests := []struct {
		source        GoogleDriveCredentialsSource
		wantAccount   *GoogleDriveAccount
		wantField     string
		wantCondition string
	}{
		{
			source:        CredentialsFromControllerServiceAccount,
			wantAccount:   serviceAccount,
			wantField:     "serviceAccount",
			wantCondition: GoogleDriveServiceAccountCondition,
		},
		{
			source:        CredentialsFromControllerWorkspaceUser,
			wantAccount:   workspaceUser,
			wantField:     "workspaceUser",
			wantCondition: GoogleDriveWorkspaceUserCondition,
		},
		// The pipeline Secret is not a ControllerConfig account at all.
		{source: CredentialsFromPipelineSecret},
		{source: GoogleDriveCredentialsSource("unknown")},
	}

	for _, tt := range tests {
		t.Run(string(tt.source), func(t *testing.T) {
			if got := config.DeclaredAccount(tt.source); got != tt.wantAccount {
				t.Errorf("DeclaredAccount() = %v, want %v", got, tt.wantAccount)
			}
			if got := tt.source.ControllerAccountField(); got != tt.wantField {
				t.Errorf("ControllerAccountField() = %q, want %q", got, tt.wantField)
			}
			if got := tt.source.ConditionType(); got != tt.wantCondition {
				t.Errorf("ConditionType() = %q, want %q", got, tt.wantCondition)
			}
			if got, want := tt.source.IsControllerAccount(), tt.wantCondition != ""; got != want {
				t.Errorf("IsControllerAccount() = %v, want %v", got, want)
			}
		})
	}
}

// A ControllerConfig without googleDriveConfig declares no account, and asking
// must not dereference nil.
func TestDeclaredAccountOnAMissingConfig(t *testing.T) {
	var config *GoogleDriveControllerConfig

	if got := config.DeclaredAccount(CredentialsFromControllerWorkspaceUser); got != nil {
		t.Errorf("DeclaredAccount() = %v, want nil", got)
	}
}
