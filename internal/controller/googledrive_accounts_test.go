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
	"context"
	"errors"
	"fmt"
	"testing"

	"cloud.google.com/go/auth"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1alpha1 "github.com/redhat-data-and-ai/unstructured-data-controller/api/v1alpha1"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive/google"
)

const (
	testWorkspaceUser    = "drive-crawler@example.com"
	testDriveNamespace   = "pipelines"
	testControllerSecret = "operator-secret"
)

var (
	testUserCredentialJSON = []byte(`{"type":"authorized_user","client_id":"id","client_secret":"secret",` +
		`"refresh_token":"token"}`)
	testServiceAccountKeyJSON = []byte(`{"type":"service_account",` +
		`"client_email":"sa@project.iam.gserviceaccount.com","private_key":"key"}`)
	errTokenRejected = &auth.Error{Body: []byte(`{"error":"invalid_grant"}`)}
)

// probeReturning is an accountProbe that answers without calling Google.
func probeReturning(email string, err error) accountProbe {
	return func(context.Context, *google.Credential) (string, error) {
		return email, err
	}
}

func workspaceUserConfig() *operatorv1alpha1.GoogleDriveControllerConfig {
	return &operatorv1alpha1.GoogleDriveControllerConfig{
		WorkspaceUser: &operatorv1alpha1.GoogleDriveAccount{Email: testWorkspaceUser},
	}
}

// withPublishedAccounts replaces the accounts SourceCrawlers see for one test.
func withPublishedAccounts(t *testing.T, accounts googleDriveAccounts) {
	t.Helper()
	previous := controllerGoogleDriveAccounts.Load()
	if accounts == nil {
		controllerGoogleDriveAccounts.Store(nil)
	} else {
		controllerGoogleDriveAccounts.Store(&accounts)
	}
	t.Cleanup(func() { controllerGoogleDriveAccounts.Store(previous) })
}

func drainRecheckRequests() {
	for {
		select {
		case <-googleDriveAccountRecheck:
		default:
			return
		}
	}
}

func TestVerifyGoogleDriveAccount(t *testing.T) {
	secretData := map[string][]byte{google.ControllerWorkspaceUser.SecretKey: testUserCredentialJSON}

	tests := []struct {
		name       string
		secretData map[string][]byte
		probe      accountProbe
		wantReason string
		wantUsable bool
		wantRetry  bool
	}{
		{
			name:       "an accepted credential for the declared address is verified",
			secretData: secretData,
			probe:      probeReturning(testWorkspaceUser, nil),
			wantReason: reasonAccountVerified,
			wantUsable: true,
		},
		{
			name:       "addresses compare without case",
			secretData: secretData,
			probe:      probeReturning("Drive-Crawler@Example.com", nil),
			wantReason: reasonAccountVerified,
			wantUsable: true,
		},
		{
			name:       "a missing key",
			secretData: map[string][]byte{},
			probe:      probeReturning(testWorkspaceUser, nil),
			wantReason: reasonAccountCredentialMissing,
		},
		{
			name:       "a service account key under the user key",
			secretData: map[string][]byte{google.ControllerWorkspaceUser.SecretKey: testServiceAccountKeyJSON},
			probe:      probeReturning(testWorkspaceUser, nil),
			wantReason: reasonAccountCredentialInvalid,
		},
		{
			// Catches a token minted while signed in as someone else.
			name:       "a credential for another account",
			secretData: secretData,
			probe:      probeReturning("someone@example.com", nil),
			wantReason: reasonAccountMismatch,
		},
		{
			name:       "a token Google rejects",
			secretData: secretData,
			probe:      probeReturning("", fmt.Errorf("AccountEmail: %w", errTokenRejected)),
			wantReason: reasonAccountTokenRejected,
		},
		{
			// Unlike the others, this may pass on its own, so it is retried.
			name:       "Drive cannot be reached",
			secretData: secretData,
			probe:      probeReturning("", errors.New("dial tcp: connection refused")),
			wantReason: reasonAccountVerificationFailed,
			wantRetry:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			checks := verifyGoogleDriveAccounts(context.Background(), workspaceUserConfig(), tt.secretData, tt.probe)

			check := checks[1]
			require.Equal(t, operatorv1alpha1.CredentialsFromControllerWorkspaceUser, check.source)
			assert.True(t, check.account.declared)
			assert.Equal(t, tt.wantReason, check.condition.Reason)
			assert.Equal(t, operatorv1alpha1.GoogleDriveWorkspaceUserCondition, check.condition.Type)
			assert.Equal(t, tt.wantUsable, check.account.credential != nil)
			assert.Equal(t, tt.wantUsable, check.condition.Status == metav1.ConditionTrue)
			assert.Equal(t, tt.wantRetry, googleDriveAccountsNeedRetry(checks))
		})
	}
}

// Nothing is checked, and nothing is reported, for an account no one declared.
func TestVerifyGoogleDriveAccountsSkipsUndeclaredAccounts(t *testing.T) {
	probe := func(context.Context, *google.Credential) (string, error) {
		t.Error("probe called for an undeclared account")
		return "", nil
	}

	checks := verifyGoogleDriveAccounts(context.Background(), nil, nil, probe)

	require.Len(t, checks, 2)
	for _, check := range checks {
		assert.False(t, check.account.declared, check.source)
		assert.Empty(t, check.condition.Type, check.source)
	}
}

func TestSetGoogleDriveAccountConditions(t *testing.T) {
	config := &operatorv1alpha1.ControllerConfig{ObjectMeta: metav1.ObjectMeta{Generation: 4}}
	config.Status.Conditions = []metav1.Condition{
		{Type: operatorv1alpha1.ConfigCondition, Status: metav1.ConditionTrue, Reason: "SuccessfullyReconciled"},
		{Type: operatorv1alpha1.GoogleDriveServiceAccountCondition, Status: metav1.ConditionTrue, Reason: reasonAccountVerified},
	}
	checks := verifyGoogleDriveAccounts(context.Background(), workspaceUserConfig(),
		map[string][]byte{}, probeReturning(testWorkspaceUser, nil))

	setGoogleDriveAccountConditions(config, checks)

	// A dead Google account must never block the pipelines that do not use it.
	assert.True(t, meta.IsStatusConditionTrue(config.Status.Conditions, operatorv1alpha1.ConfigCondition))
	assert.Nil(t, meta.FindStatusCondition(config.Status.Conditions, operatorv1alpha1.GoogleDriveServiceAccountCondition),
		"the condition of an account no longer declared is removed")
	workspaceUser := meta.FindStatusCondition(config.Status.Conditions, operatorv1alpha1.GoogleDriveWorkspaceUserCondition)
	require.NotNil(t, workspaceUser)
	assert.Equal(t, metav1.ConditionFalse, workspaceUser.Status)
	assert.Equal(t, reasonAccountCredentialMissing, workspaceUser.Reason)
	assert.Equal(t, int64(4), workspaceUser.ObservedGeneration)
}

func TestControllerGoogleDriveCredential(t *testing.T) {
	credential, err := google.ParseCredential(testUserCredentialJSON, google.AuthorizedUser)
	require.NoError(t, err)
	workspaceUser := operatorv1alpha1.CredentialsFromControllerWorkspaceUser

	tests := []struct {
		name      string
		published googleDriveAccounts
		wantErr   string
	}{
		{name: "before ControllerConfig is reconciled", published: nil, wantErr: "has not verified"},
		{
			name:      "an account ControllerConfig does not declare",
			published: googleDriveAccounts{},
			wantErr:   "ControllerConfig declares no workspaceUser",
		},
		{
			name:      "an account that failed its check",
			published: googleDriveAccounts{workspaceUser: {declared: true}},
			wantErr:   operatorv1alpha1.GoogleDriveWorkspaceUserCondition,
		},
		{
			name:      "a verified account",
			published: googleDriveAccounts{workspaceUser: {declared: true, credential: credential}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			withPublishedAccounts(t, tt.published)

			got, err := controllerGoogleDriveCredential(workspaceUser)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Same(t, credential, got)
		})
	}
}

// One queued request covers every crawl that saw the same dead token, so
// asking again must not block the crawl.
func TestRequestGoogleDriveAccountRecheckNeverBlocks(t *testing.T) {
	drainRecheckRequests()
	t.Cleanup(drainRecheckRequests)

	requestGoogleDriveAccountRecheck(testDriveNamespace)
	requestGoogleDriveAccountRecheck(testDriveNamespace)

	request := <-googleDriveAccountRecheck
	assert.Equal(t, operatorv1alpha1.ControllerConfigName, request.Object.GetName())
	assert.Equal(t, testDriveNamespace, request.Object.GetNamespace())
	select {
	case <-googleDriveAccountRecheck:
		t.Fatal("a second request was queued")
	default:
	}
}

func TestGoogleDriveAccountError(t *testing.T) {
	tests := []struct {
		name        string
		source      operatorv1alpha1.GoogleDriveCredentialsSource
		err         error
		wantRecheck bool
		wantMessage string
	}{
		{
			name:        "a controller-level token Google rejects",
			source:      operatorv1alpha1.CredentialsFromControllerWorkspaceUser,
			err:         fmt.Errorf("AccountEmail: %w", errTokenRejected),
			wantRecheck: true,
			wantMessage: "workspaceUser credential was rejected by Google and has to be minted again",
		},
		{
			// The pipeline Secret has no ControllerConfig condition to update.
			name:        "a pipeline Secret token Google rejects",
			source:      operatorv1alpha1.CredentialsFromPipelineSecret,
			err:         errTokenRejected,
			wantMessage: "failed to resolve the Google account",
		},
		{
			name:        "a controller-level account Drive cannot reach",
			source:      operatorv1alpha1.CredentialsFromControllerWorkspaceUser,
			err:         errors.New("dial tcp: connection refused"),
			wantMessage: "failed to resolve the Google account",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			drainRecheckRequests()
			t.Cleanup(drainRecheckRequests)

			err := googleDriveAccountError(testDriveNamespace, tt.source, tt.err)

			require.ErrorContains(t, err, tt.wantMessage)
			require.ErrorIs(t, err, tt.err)
			assert.Equal(t, tt.wantRecheck, len(googleDriveAccountRecheck) == 1)
		})
	}
}

// fakeReader serves fixed objects through Get and List, the only calls the
// code under test makes.
type fakeReader struct {
	client.Client
	secret  *corev1.Secret
	configs []operatorv1alpha1.ControllerConfig
}

func (f *fakeReader) Get(_ context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	secret, ok := obj.(*corev1.Secret)
	if !ok || f.secret == nil || key != client.ObjectKeyFromObject(f.secret) {
		return fmt.Errorf("unexpected Get of %T %s", obj, key)
	}
	f.secret.DeepCopyInto(secret)
	return nil
}

func (f *fakeReader) List(_ context.Context, list client.ObjectList, opts ...client.ListOption) error {
	configs, ok := list.(*operatorv1alpha1.ControllerConfigList)
	if !ok {
		return fmt.Errorf("unexpected List of %T", list)
	}
	listOptions := &client.ListOptions{}
	listOptions.ApplyOptions(opts)
	for _, config := range f.configs {
		if config.Namespace == listOptions.Namespace {
			configs.Items = append(configs.Items, config)
		}
	}
	return nil
}

// A changed Secret only wakes the ControllerConfig that reads it.
func TestControllerConfigsForSecret(t *testing.T) {
	reconciler := &ControllerConfigReconciler{Client: &fakeReader{configs: []operatorv1alpha1.ControllerConfig{
		{
			ObjectMeta: metav1.ObjectMeta{Name: operatorv1alpha1.ControllerConfigName, Namespace: testDriveNamespace},
			Spec:       operatorv1alpha1.ControllerConfigSpec{SecretRef: testControllerSecret},
		},
	}}}

	tests := []struct {
		name   string
		secret types.NamespacedName
		want   int
	}{
		{name: "the controller Secret", secret: types.NamespacedName{Namespace: testDriveNamespace, Name: testControllerSecret}, want: 1},
		{name: "a pipeline Secret", secret: types.NamespacedName{Namespace: testDriveNamespace, Name: "pipeline-secret"}, want: 0},
		{
			name:   "a same-named Secret in another namespace",
			secret: types.NamespacedName{Namespace: "elsewhere", Name: testControllerSecret},
			want:   0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: tt.secret.Name, Namespace: tt.secret.Namespace}}

			requests := reconciler.controllerConfigsForSecret(context.Background(), secret)

			require.Len(t, requests, tt.want)
			if tt.want == 1 {
				assert.Equal(t, operatorv1alpha1.ControllerConfigName, requests[0].Name)
			}
		})
	}
}

// The crawl uses exactly the source credentialsFrom names and never another.
func TestSourceCrawlerGoogleDriveCredential(t *testing.T) {
	published, err := google.ParseCredential(testUserCredentialJSON, google.AuthorizedUser)
	require.NoError(t, err)
	withPublishedAccounts(t, googleDriveAccounts{
		operatorv1alpha1.CredentialsFromControllerWorkspaceUser: {declared: true, credential: published},
	})
	reconciler := &SourceCrawlerReconciler{Client: &fakeReader{secret: &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "pipeline-secret", Namespace: testDriveNamespace},
		Data:       map[string][]byte{google.PipelineServiceAccountKey: testServiceAccountKeyJSON},
	}}}
	crawler := &operatorv1alpha1.SourceCrawler{
		ObjectMeta: metav1.ObjectMeta{Name: "crawl", Namespace: testDriveNamespace},
		Spec:       operatorv1alpha1.SourceCrawlerSpec{SecretRef: "pipeline-secret"},
	}

	t.Run("pipelineSecret reads the pipeline Secret", func(t *testing.T) {
		credential, err := reconciler.googleDriveCredential(context.Background(), crawler,
			operatorv1alpha1.CredentialsFromPipelineSecret)
		require.NoError(t, err)
		assert.Equal(t, google.ServiceAccount, credential.Type())
	})

	t.Run("a controller-level source uses the verified account", func(t *testing.T) {
		credential, err := reconciler.googleDriveCredential(context.Background(), crawler,
			operatorv1alpha1.CredentialsFromControllerWorkspaceUser)
		require.NoError(t, err)
		assert.Same(t, published, credential)
	})

	t.Run("an undeclared controller-level source is refused", func(t *testing.T) {
		_, err := reconciler.googleDriveCredential(context.Background(), crawler,
			operatorv1alpha1.CredentialsFromControllerServiceAccount)
		require.ErrorContains(t, err, "ControllerConfig declares no serviceAccount")
	})

	t.Run("an unknown source is refused", func(t *testing.T) {
		_, err := reconciler.googleDriveCredential(context.Background(), crawler, "somewhere")
		require.ErrorContains(t, err, "unsupported credentialsFrom")
	})
}
