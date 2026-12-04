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

package controller

import (
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/yaml"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive/ldap"
)

const operatorSecretSamplePath = "../../config/samples/unstructured-secret.yaml"

// operatorSecretSample returns the operator-level Secret from the sample
// manifest. Anyone standing the controller up copies that file, so it is the
// de facto interface for every credential the controller reads.
func operatorSecretSample(t *testing.T) corev1.Secret {
	t.Helper()

	raw, err := os.ReadFile(operatorSecretSamplePath)
	require.NoError(t, err)

	// The sample holds the operator and pipeline Secrets in one file.
	for _, document := range strings.Split(string(raw), "\n---\n") {
		var secret corev1.Secret
		require.NoError(t, yaml.Unmarshal([]byte(document), &secret))
		if secret.Name == "operator-secret" {
			return secret
		}
	}

	t.Fatalf("no operator-secret document in %s", operatorSecretSamplePath)
	return corev1.Secret{}
}

// A credential the controller looks for under one name and the sample
// advertises under another is invisible: the settings stay unconfigured and
// every document converts on the standard pipeline while the stage reports
// success.
func TestSampleSecretDeclaresTheKeysTheControllerReads(t *testing.T) {
	secret := operatorSecretSample(t)

	// Only the keys this package reads by name. Listing every key in the
	// sample would turn an unrelated addition into a failure here.
	for _, key := range []string{
		"DOCLING_USER_KEY",
		"VLM_API_KEY",
		vlmPipelineAPIKeySecretKey,
	} {
		assert.Contains(t, secret.StringData, key,
			"the controller reads this key, so the sample must declare it")
	}
}

// The reverse of the test above: a key in the sample that no code reads is
// just as misleading, because an operator who fills it in gets nothing and no
// error. This caught VLM_PIPELINE_API_KEY being documented as NEMOTRON_API_KEY.
func TestSampleSecretDeclaresNoUnreadVLMKey(t *testing.T) {
	secret := operatorSecretSample(t)

	// Ranging a nil map runs zero iterations, so without this the test passes
	// vacuously if the sample switches to the equally valid data form.
	require.NotEmpty(t, secret.StringData,
		"the sample must use stringData, or this test asserts nothing")

	for key := range secret.StringData {
		if !strings.Contains(key, "VLM") && !strings.Contains(key, "NEMOTRON") {
			continue
		}
		assert.Contains(t, []string{"VLM_API_KEY", vlmPipelineAPIKeySecretKey}, key,
			"the sample declares a model credential no code reads")
	}
}

// fakeLDAPClient stands in for an open LDAP client. The tests never call it.
type fakeLDAPClient struct{ ldap.Client }

func TestOpenLDAPClient(t *testing.T) {
	openConfig := ldap.Config{
		Server:       "ldap://ldap.example.com:389",
		BindUserName: "reader",
		BindPassword: "bind-password-under-test",
		Attributes:   []string{"uid", "mail"},
	}
	rotatedPassword := openConfig
	rotatedPassword.BindPassword = "rotated-password-under-test"
	errDial := errors.New("dial failed")
	openClient := &fakeLDAPClient{}

	tests := []struct {
		name       string
		openClient ldap.Client
		cfg        ldap.Config
		initErr    error
		wantOpened bool
	}{
		{name: "the first reconcile opens a client", cfg: openConfig, wantOpened: true},
		{name: "an unchanged configuration keeps the open client", openClient: openClient, cfg: openConfig},
		{
			name:       "a rotated bind password opens a new client",
			openClient: openClient,
			cfg:        rotatedPassword,
			wantOpened: true,
		},
		{
			name:       "a client that fails to open leaves the previous one in place",
			openClient: openClient,
			cfg:        rotatedPassword,
			initErr:    errDial,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			previousClient, previousConfig := LDAPClient, ldapClientConfig
			t.Cleanup(func() { LDAPClient, ldapClientConfig = previousClient, previousConfig })
			LDAPClient, ldapClientConfig = tt.openClient, openConfig

			newClient := &fakeLDAPClient{}
			initCalls := 0
			initLDAP := func(ldap.Config) (ldap.Client, error) {
				initCalls++
				if tt.initErr != nil {
					return nil, tt.initErr
				}
				return newClient, nil
			}

			err := openLDAPClient(tt.cfg, initLDAP)
			if tt.initErr != nil {
				require.ErrorIs(t, err, tt.initErr)
				assert.Same(t, openClient, LDAPClient)
				assert.Equal(t, openConfig, ldapClientConfig,
					"the failed configuration must not be recorded, or the next reconcile would not retry it")
				return
			}
			require.NoError(t, err)
			if tt.wantOpened {
				assert.Equal(t, 1, initCalls)
				assert.Same(t, newClient, LDAPClient)
				assert.Equal(t, tt.cfg, ldapClientConfig)
				return
			}
			assert.Zero(t, initCalls, "an unchanged configuration must not open another connection")
			assert.Same(t, openClient, LDAPClient)
		})
	}
}
