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
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/auth"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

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
		name           string
		secretData     map[string][]byte
		probe          accountProbe
		wantReason     string
		wantUsable     bool
		wantRetryAfter time.Duration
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
			// Usually for good, but a brand-new key is rejected for a while too,
			// and nothing else would ever check it again.
			name:           "a token Google rejects",
			secretData:     secretData,
			probe:          probeReturning("", fmt.Errorf("AccountEmail: %w", errTokenRejected)),
			wantReason:     reasonAccountTokenRejected,
			wantRetryAfter: googleDriveTokenRecheckInterval,
		},
		{
			name:           "Drive cannot be reached",
			secretData:     secretData,
			probe:          probeReturning("", errors.New("dial tcp: connection refused")),
			wantReason:     reasonAccountVerificationFailed,
			wantRetryAfter: googleDriveAccountRetryInterval,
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
			assert.Equal(t, tt.wantRetryAfter, googleDriveAccountsRetryAfter(checks))
		})
	}
}

func TestVerifyGoogleDriveAccountBoundsTheProbe(t *testing.T) {
	secretData := map[string][]byte{google.ControllerWorkspaceUser.SecretKey: testUserCredentialJSON}

	tests := []struct {
		name           string
		probeErr       error
		wantReason     string
		wantUsable     bool
		wantMessage    string
		wantRetryAfter time.Duration
	}{
		{
			name:        "a probe that answers within its deadline is verified",
			wantReason:  reasonAccountVerified,
			wantUsable:  true,
			wantMessage: "it belongs to " + testWorkspaceUser,
		},
		{
			name:           "a probe that runs past its deadline fails and is retried",
			probeErr:       fmt.Errorf("AccountEmail: %w", context.DeadlineExceeded),
			wantReason:     reasonAccountVerificationFailed,
			wantMessage:    context.DeadlineExceeded.Error(),
			wantRetryAfter: googleDriveAccountRetryInterval,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Waiting out the real deadline would take a minute, so the probe
			// checks it was given one and answers as the call would have.
			probe := func(ctx context.Context, _ *google.Credential) (string, error) {
				deadline, ok := ctx.Deadline()
				if !ok {
					t.Error("the account probe was given no deadline")
				}
				assert.WithinDuration(t, time.Now().Add(googleDriveAccountProbeTimeout), deadline, 5*time.Second)
				if tt.probeErr != nil {
					return "", tt.probeErr
				}
				return testWorkspaceUser, nil
			}

			checks := verifyGoogleDriveAccounts(context.Background(), workspaceUserConfig(), secretData, probe)

			check := checks[1]
			assert.Equal(t, tt.wantReason, check.condition.Reason)
			assert.Equal(t, tt.wantUsable, check.account.credential != nil)
			assert.Contains(t, check.condition.Message, tt.wantMessage)
			assert.Equal(t, tt.wantRetryAfter, googleDriveAccountsRetryAfter(checks))
		})
	}
}

func TestGoogleDriveAccountsRetryAfter(t *testing.T) {
	rejected := googleDriveAccountCheck{retryAfter: googleDriveTokenRecheckInterval}
	unreachable := googleDriveAccountCheck{retryAfter: googleDriveAccountRetryInterval}
	verified := googleDriveAccountCheck{}

	tests := []struct {
		name   string
		checks []googleDriveAccountCheck
		want   time.Duration
	}{
		{name: "the sooner of two retries wins", checks: []googleDriveAccountCheck{rejected, unreachable}, want: time.Minute},
		{name: "a check with no retry does not cancel another's", checks: []googleDriveAccountCheck{verified, rejected},
			want: 10 * time.Minute},
		{name: "nothing to retry", checks: []googleDriveAccountCheck{verified, verified}, want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, googleDriveAccountsRetryAfter(tt.checks))
		})
	}
}

// Crawls that failed while an account was unusable are woken when its condition
// turns True, and on no other ControllerConfig change.
func TestGoogleDriveAccountBecameReady(t *testing.T) {
	configWith := func(conditions ...metav1.Condition) *operatorv1alpha1.ControllerConfig {
		return &operatorv1alpha1.ControllerConfig{Status: operatorv1alpha1.ControllerConfigStatus{Conditions: conditions}}
	}
	condition := func(conditionType string, status metav1.ConditionStatus) metav1.Condition {
		return metav1.Condition{Type: conditionType, Status: status}
	}
	workspaceUser := operatorv1alpha1.GoogleDriveWorkspaceUserCondition

	tests := []struct {
		name          string
		before, after *operatorv1alpha1.ControllerConfig
		want          bool
	}{
		{
			name:   "an account fixed after it failed",
			before: configWith(condition(workspaceUser, metav1.ConditionFalse)),
			after:  configWith(condition(workspaceUser, metav1.ConditionTrue)),
			want:   true,
		},
		{
			name:   "an account declared and verified",
			before: configWith(),
			after:  configWith(condition(operatorv1alpha1.GoogleDriveServiceAccountCondition, metav1.ConditionTrue)),
			want:   true,
		},
		{
			name:   "an account verified again",
			before: configWith(condition(workspaceUser, metav1.ConditionTrue)),
			after:  configWith(condition(workspaceUser, metav1.ConditionTrue)),
		},
		{
			name:   "an account that stopped being usable",
			before: configWith(condition(workspaceUser, metav1.ConditionTrue)),
			after:  configWith(condition(workspaceUser, metav1.ConditionFalse)),
		},
		{
			name:   "another condition turning True",
			before: configWith(condition(operatorv1alpha1.ConfigCondition, metav1.ConditionFalse)),
			after:  configWith(condition(operatorv1alpha1.ConfigCondition, metav1.ConditionTrue)),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := googleDriveAccountBecameReady().Update(event.UpdateEvent{ObjectOld: tt.before, ObjectNew: tt.after})
			assert.Equal(t, tt.want, got)
		})
	}

	t.Run("a ControllerConfig seen for the first time", func(t *testing.T) {
		created := configWith(condition(workspaceUser, metav1.ConditionTrue))
		assert.False(t, googleDriveAccountBecameReady().Create(event.CreateEvent{Object: created}))
	})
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
	credential, err := google.ParseCredential(testUserCredentialJSON, option.AuthorizedUser)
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
	secret   *corev1.Secret
	configs  []operatorv1alpha1.ControllerConfig
	crawlers []operatorv1alpha1.SourceCrawler
	listErr  error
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
	if f.listErr != nil {
		return f.listErr
	}
	listOptions := &client.ListOptions{}
	listOptions.ApplyOptions(opts)
	switch items := list.(type) {
	case *operatorv1alpha1.ControllerConfigList:
		for _, config := range f.configs {
			if config.Namespace == listOptions.Namespace {
				items.Items = append(items.Items, config)
			}
		}
	case *operatorv1alpha1.SourceCrawlerList:
		for _, crawler := range f.crawlers {
			if crawler.Namespace == listOptions.Namespace {
				items.Items = append(items.Items, crawler)
			}
		}
	default:
		return fmt.Errorf("unexpected List of %T", list)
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
	published, err := google.ParseCredential(testUserCredentialJSON, option.AuthorizedUser)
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
		assert.Equal(t, option.ServiceAccount, credential.Type())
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

// When a controller-level account turns usable, only the crawls that failed on it
// are woken: a healthy crawl would otherwise crawl Drive again for nothing.
func TestFindControllerAccountDependents(t *testing.T) {
	failed := []metav1.Condition{{Type: operatorv1alpha1.SourceCrawlerCondition, Status: metav1.ConditionFalse}}
	ready := []metav1.Condition{{Type: operatorv1alpha1.SourceCrawlerCondition, Status: metav1.ConditionTrue}}
	driveCrawler := func(name string, credentialsFrom operatorv1alpha1.GoogleDriveCredentialsSource,
		conditions []metav1.Condition) operatorv1alpha1.SourceCrawler {
		return operatorv1alpha1.SourceCrawler{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testDriveNamespace},
			Spec: operatorv1alpha1.SourceCrawlerSpec{SourceCrawlerConfig: operatorv1alpha1.SourceCrawlerConfig{
				Type:              operatorv1alpha1.TypeGoogleDrive,
				GoogleDriveConfig: &operatorv1alpha1.GoogleDriveConfig{CredentialsFrom: &credentialsFrom},
			}},
			Status: operatorv1alpha1.SourceCrawlerStatus{Conditions: conditions},
		}
	}
	gitCrawler := operatorv1alpha1.SourceCrawler{
		ObjectMeta: metav1.ObjectMeta{Name: "git", Namespace: testDriveNamespace},
		Spec: operatorv1alpha1.SourceCrawlerSpec{SourceCrawlerConfig: operatorv1alpha1.SourceCrawlerConfig{
			Type: operatorv1alpha1.TypeGit,
		}},
		Status: operatorv1alpha1.SourceCrawlerStatus{Conditions: failed},
	}
	elsewhere := driveCrawler("elsewhere", operatorv1alpha1.CredentialsFromControllerWorkspaceUser, failed)
	elsewhere.Namespace = "elsewhere"
	config := &operatorv1alpha1.ControllerConfig{
		ObjectMeta: metav1.ObjectMeta{Name: operatorv1alpha1.ControllerConfigName, Namespace: testDriveNamespace},
		Status: operatorv1alpha1.ControllerConfigStatus{Conditions: []metav1.Condition{
			{Type: operatorv1alpha1.GoogleDriveWorkspaceUserCondition, Status: metav1.ConditionTrue},
			{Type: operatorv1alpha1.GoogleDriveServiceAccountCondition, Status: metav1.ConditionFalse},
		}},
	}

	t.Run("wakes failed crawls on the account now usable", func(t *testing.T) {
		reconciler := &SourceCrawlerReconciler{Client: &fakeReader{crawlers: []operatorv1alpha1.SourceCrawler{
			driveCrawler("failed-on-user", operatorv1alpha1.CredentialsFromControllerWorkspaceUser, failed),
			driveCrawler("ready-on-user", operatorv1alpha1.CredentialsFromControllerWorkspaceUser, ready),
			driveCrawler("failed-on-service-account", operatorv1alpha1.CredentialsFromControllerServiceAccount, failed),
			driveCrawler("failed-on-pipeline-secret", operatorv1alpha1.CredentialsFromPipelineSecret, failed),
			gitCrawler,
			elsewhere,
		}}}

		requests := reconciler.findControllerAccountDependents(context.Background(), config)

		require.Len(t, requests, 1)
		assert.Equal(t, types.NamespacedName{Namespace: testDriveNamespace, Name: "failed-on-user"}, requests[0].NamespacedName)
	})

	t.Run("wakes nothing when the crawls cannot be listed", func(t *testing.T) {
		reconciler := &SourceCrawlerReconciler{Client: &fakeReader{
			crawlers: []operatorv1alpha1.SourceCrawler{
				driveCrawler("failed-on-user", operatorv1alpha1.CredentialsFromControllerWorkspaceUser, failed),
			},
			listErr: errors.New("cache not synced"),
		}}

		assert.Empty(t, reconciler.findControllerAccountDependents(context.Background(), config))
	})
}

func TestWithAccountProbeTimeout(t *testing.T) {
	errLookup := errors.New("drive unreachable")

	tests := []struct {
		name      string
		lookupErr error
		wantEmail string
	}{
		{name: "the lookup runs under the deadline and its answer is returned", wantEmail: testWorkspaceUser},
		{name: "the lookup's error is returned unchanged", lookupErr: fmt.Errorf("AccountEmail: %w", errLookup)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			email, err := withAccountProbeTimeout(context.Background(), func(ctx context.Context) (string, error) {
				deadline, ok := ctx.Deadline()
				require.True(t, ok, "the lookup was given no deadline")
				assert.WithinDuration(t, time.Now().Add(googleDriveAccountProbeTimeout), deadline, 5*time.Second)
				if tt.lookupErr != nil {
					return "", tt.lookupErr
				}
				return testWorkspaceUser, nil
			})

			if tt.lookupErr != nil {
				require.ErrorIs(t, err, errLookup)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantEmail, email)
		})
	}
}

// An error can carry a whole HTTP response body, such as a proxy's block page.
// Unbounded, the condition fails status validation and the ControllerConfig
// reconcile returns before it finishes setting up the shared clients.
func TestFailedAccountCheckBoundsTheMessage(t *testing.T) {
	body := strings.Repeat("<html>blocked by proxy</html>", 2000)
	check := failedAccountCheck(operatorv1alpha1.CredentialsFromControllerWorkspaceUser,
		reasonAccountVerificationFailed, errors.New("verifying the account: "+body))

	assert.LessOrEqual(t, len(check.condition.Message), 4096)
	assert.True(t, strings.HasPrefix(check.condition.Message, "verifying the account: "))
	assert.Equal(t, metav1.ConditionFalse, check.condition.Status)
	assert.Equal(t, reasonAccountVerificationFailed, check.condition.Reason)
}
