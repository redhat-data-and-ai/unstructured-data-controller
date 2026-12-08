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

package controllerutils

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"google.golang.org/api/option"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive/google"
)

const (
	testSecretName = "pipeline-secret"
	testNamespace  = "pipelines"
)

// secretReader serves one Secret through Get, the only call the helper makes.
type secretReader struct {
	client.Client
	secret *corev1.Secret
}

func (r secretReader) Get(_ context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	secret, ok := obj.(*corev1.Secret)
	if !ok {
		return fmt.Errorf("unexpected object type %T", obj)
	}
	if r.secret == nil || key.Name != r.secret.Name || key.Namespace != r.secret.Namespace {
		return apierrors.NewNotFound(schema.GroupResource{Resource: "secrets"}, key.Name)
	}
	r.secret.DeepCopyInto(secret)
	return nil
}

func pipelineSecret(data map[string][]byte) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: testSecretName, Namespace: testNamespace},
		Data:       data,
	}
}

func TestGDriveCredentialFromSecret(t *testing.T) {
	userCredential := []byte(`{"type":"authorized_user","client_id":"id","client_secret":"secret",` +
		`"refresh_token":"token"}`)
	serviceAccountKey := []byte(`{"type":"service_account","client_email":"sa@project.iam.gserviceaccount.com",` +
		`"private_key":"key"}`)

	tests := []struct {
		name       string
		secretName string
		secret     *corev1.Secret
		wantType   option.CredentialsType
		check      func(t *testing.T, err error)
	}{
		{
			name:       "a Secret holding a user credential yields it",
			secretName: testSecretName,
			secret:     pipelineSecret(map[string][]byte{google.PipelineWorkspaceUserKey: userCredential}),
			wantType:   option.AuthorizedUser,
		},
		{
			name:       "a Secret holding a service account key yields it",
			secretName: testSecretName,
			secret:     pipelineSecret(map[string][]byte{google.PipelineServiceAccountKey: serviceAccountKey}),
			wantType:   option.ServiceAccount,
		},
		{
			name:       "an empty secretRef is refused",
			secretName: "",
			check: func(t *testing.T, err error) {
				t.Helper()
				if err == nil || !strings.Contains(err.Error(), "secretRef is required") {
					t.Errorf("error = %v, want one saying secretRef is required", err)
				}
			},
		},
		{
			name:       "a missing Secret stays a NotFound error",
			secretName: testSecretName,
			check: func(t *testing.T, err error) {
				t.Helper()
				if !apierrors.IsNotFound(err) {
					t.Errorf("error = %v, want a NotFound", err)
				}
			},
		},
		{
			name:       "a Secret holding both credentials is refused and named",
			secretName: testSecretName,
			secret: pipelineSecret(map[string][]byte{
				google.PipelineServiceAccountKey: serviceAccountKey,
				google.PipelineWorkspaceUserKey:  userCredential,
			}),
			check: func(t *testing.T, err error) {
				t.Helper()
				if !errors.Is(err, google.ErrConflictingCredentials) || !strings.Contains(err.Error(), testSecretName) {
					t.Errorf("error = %v, want ErrConflictingCredentials naming %s", err, testSecretName)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reader := secretReader{secret: tt.secret}

			credential, err := GDriveCredentialFromSecret(context.Background(), reader, tt.secretName, testNamespace)
			if tt.check != nil {
				tt.check(t, err)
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
