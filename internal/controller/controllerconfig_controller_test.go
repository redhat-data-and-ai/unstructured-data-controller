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
	"maps"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	operatorv1alpha1 "github.com/redhat-data-and-ai/unstructured-data-controller/api/v1alpha1"
	"github.com/redhat-data-and-ai/unstructured-data-controller/internal/controller/controllerutils"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/awsclienthandler"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/docling"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive/google"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive/ldap"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/langchain"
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

			opened, err := openLDAPClient(tt.cfg, initLDAP)
			if tt.initErr != nil {
				require.ErrorIs(t, err, tt.initErr)
				require.ErrorContains(t, err, "opening LDAP client")
				assert.False(t, opened)
				assert.Same(t, openClient, LDAPClient)
				assert.Equal(t, openConfig, ldapClientConfig,
					"the failed configuration must not be recorded, or the next reconcile would not retry it")
				return
			}
			require.NoError(t, err)
			// The reconciler keeps its LDAP cache unless a new client was opened.
			assert.Equal(t, tt.wantOpened, opened)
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

// The ControllerConfig reconciles again on Secret changes, recheck requests and
// account retries. A client built anew each time would start with an empty
// semaphore while tasks in flight still hold slots on the old one.
func TestSetDoclingClient(t *testing.T) {
	cfg := docling.ClientConfig{URL: "http://docling.example.com", MaxConcurrentRequests: 2, HTTPTimeout: time.Minute}
	raisedLimit := cfg
	raisedLimit.MaxConcurrentRequests = 4
	rotatedKey := cfg
	rotatedKey.Key = "rotated-key-under-test"

	tests := []struct {
		name      string
		hasClient bool
		cfg       docling.ClientConfig
		wantBuilt bool
	}{
		{name: "the first reconcile builds a client", cfg: cfg, wantBuilt: true},
		{name: "an unchanged configuration keeps the client", hasClient: true, cfg: cfg},
		{name: "a changed limit builds a new client", hasClient: true, cfg: raisedLimit, wantBuilt: true},
		{name: "a rotated key builds a new client", hasClient: true, cfg: rotatedKey, wantBuilt: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			previousClient, previousConfig := doclingClient, doclingClientConfig
			t.Cleanup(func() { doclingClient, doclingClientConfig = previousClient, previousConfig })
			doclingClient, doclingClientConfig = nil, cfg
			if tt.hasClient {
				builtConfig := cfg
				doclingClient = docling.NewClientFromURL(&builtConfig)
			}
			current := doclingClient

			setDoclingClient(tt.cfg)

			if !tt.wantBuilt {
				assert.Same(t, current, doclingClient)
				return
			}
			require.NotNil(t, doclingClient)
			if current != nil {
				assert.NotSame(t, current, doclingClient)
			}
			assert.Equal(t, tt.cfg.MaxConcurrentRequests, doclingClient.ClientConfig.MaxConcurrentRequests)
			assert.Equal(t, tt.cfg.Key, doclingClient.ClientConfig.Key)
			assert.Equal(t, tt.cfg, doclingClientConfig)
		})
	}
}

func TestSetLangchainClient(t *testing.T) {
	tests := []struct {
		name          string
		currentLimit  int64
		limit         int64
		wantNewClient bool
	}{
		{name: "the first reconcile builds a client", limit: 2, wantNewClient: true},
		{name: "an unchanged limit keeps the client", currentLimit: 2, limit: 2},
		{name: "a changed limit builds a new client", currentLimit: 2, limit: 4, wantNewClient: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			previousClient := langchainClient
			t.Cleanup(func() { langchainClient = previousClient })
			langchainClient = nil
			if tt.currentLimit != 0 {
				langchainClient = langchain.NewClient(langchain.ClientConfig{MaxConcurrentRequests: tt.currentLimit})
			}
			current := langchainClient

			setLangchainClient(tt.limit)

			require.NotNil(t, langchainClient)
			assert.Equal(t, tt.limit, langchainClient.ClientConfig.MaxConcurrentRequests)
			if tt.wantNewClient {
				assert.NotSame(t, current, langchainClient)
			} else {
				assert.Same(t, current, langchainClient)
			}
		})
	}
}

// The embeddings reconciler reads the map while the ControllerConfig reconciles,
// so it must be swapped whole and never written into.
func TestSetEmbeddingModelCredentials(t *testing.T) {
	model := Model("nomic-ai/nomic-embed-text-v1.5")
	newCredentials := func(apiKey string) map[Model]ModelCredentials {
		return map[Model]ModelCredentials{model: {Endpoint: "https://embeddings.example.com", APIKey: apiKey}}
	}

	tests := []struct {
		name        string
		credentials map[Model]ModelCredentials
		wantSwapped bool
	}{
		{name: "unchanged credentials keep the current map", credentials: newCredentials("key-under-test")},
		{
			name:        "a rotated key swaps in the new map",
			credentials: newCredentials("rotated-key-under-test"),
			wantSwapped: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			previous := embeddingModelCredentials
			t.Cleanup(func() { embeddingModelCredentials = previous })
			current := newCredentials("key-under-test")
			embeddingModelCredentials = current

			setEmbeddingModelCredentials(tt.credentials)

			wantMap := current
			if tt.wantSwapped {
				wantMap = tt.credentials
			}
			assert.Equal(t, reflect.ValueOf(wantMap).Pointer(), reflect.ValueOf(embeddingModelCredentials).Pointer())
			assert.Equal(t, newCredentials("key-under-test"), current, "the map readers may hold must not be written into")
		})
	}
}

// fakeGoogleClient stands in for a built Google client. The tests never call it.
type fakeGoogleClient struct{ google.GoogleClient }

func TestSetGroupsReaderClient(t *testing.T) {
	key := []byte(`{"type":"service_account","client_email":"groups@project.iam.gserviceaccount.com",` +
		`"private_key":"key-under-test"}`)
	rotatedKey := []byte(`{"type":"service_account","client_email":"groups@project.iam.gserviceaccount.com",` +
		`"private_key":"rotated-key-under-test"}`)
	currentClient := &fakeGoogleClient{}

	tests := []struct {
		name          string
		currentClient google.GoogleClient
		key           []byte
		wantBuilt     bool
		wantErr       error
	}{
		{name: "the first reconcile builds a client", key: key, wantBuilt: true},
		{name: "an unchanged key keeps the client", currentClient: currentClient, key: key},
		{name: "a rotated key builds a new client", currentClient: currentClient, key: rotatedKey, wantBuilt: true},
		{
			name:          "a key that is not a service account is refused",
			currentClient: currentClient,
			key:           testUserCredentialJSON,
			wantErr:       google.ErrInvalidCredential,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			previousClient, previousKey := GlobalGoogleClient, groupsReaderCredential
			t.Cleanup(func() { GlobalGoogleClient, groupsReaderCredential = previousClient, previousKey })
			GlobalGoogleClient, groupsReaderCredential = tt.currentClient, key

			built, err := setGroupsReaderClient(context.Background(), tt.key)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.False(t, built)
				assert.Same(t, currentClient, GlobalGoogleClient, "a key that fails to build must leave the previous client in place")
				assert.Equal(t, key, groupsReaderCredential)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantBuilt, built)
			if !tt.wantBuilt {
				assert.Same(t, currentClient, GlobalGoogleClient)
				return
			}
			require.NotNil(t, GlobalGoogleClient)
			t.Cleanup(GlobalGoogleClient.Close)
			assert.NotSame(t, currentClient, GlobalGoogleClient)
			assert.Equal(t, tt.key, groupsReaderCredential)
		})
	}
}

// reconcileClient serves one ControllerConfig and its Secret, and keeps the
// labels and status the reconciler writes back. A nil secret is not found.
type reconcileClient struct {
	client.Client
	config         *operatorv1alpha1.ControllerConfig
	secret         *corev1.Secret
	patchErr       error
	statusPatchErr error
}

func (c *reconcileClient) Get(_ context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	switch target := obj.(type) {
	case *operatorv1alpha1.ControllerConfig:
		c.config.DeepCopyInto(target)
	case *corev1.Secret:
		if c.secret == nil {
			return apierrors.NewNotFound(corev1.Resource("secrets"), key.Name)
		}
		c.secret.DeepCopyInto(target)
	default:
		return fmt.Errorf("unexpected Get of %T %s", obj, key)
	}
	return nil
}

func (c *reconcileClient) Patch(_ context.Context, obj client.Object, _ client.Patch, _ ...client.PatchOption) error {
	if c.patchErr != nil {
		return c.patchErr
	}
	config, ok := obj.(*operatorv1alpha1.ControllerConfig)
	if !ok {
		return fmt.Errorf("unexpected patch of %T", obj)
	}
	c.config.Labels = maps.Clone(config.Labels)
	return nil
}

func (c *reconcileClient) Status() client.SubResourceWriter { return reconcileStatusWriter{owner: c} }

type reconcileStatusWriter struct {
	client.SubResourceWriter
	owner *reconcileClient
}

func (w reconcileStatusWriter) Patch(
	_ context.Context, obj client.Object, _ client.Patch, _ ...client.SubResourcePatchOption,
) error {
	if w.owner.statusPatchErr != nil {
		return w.owner.statusPatchErr
	}
	return w.store(obj)
}

func (w reconcileStatusWriter) Update(_ context.Context, obj client.Object, _ ...client.SubResourceUpdateOption) error {
	return w.store(obj)
}

func (w reconcileStatusWriter) store(obj client.Object) error {
	config, ok := obj.(*operatorv1alpha1.ControllerConfig)
	if !ok {
		return fmt.Errorf("unexpected status write of %T", obj)
	}
	config.Status.DeepCopyInto(&w.owner.config.Status)
	return nil
}

// restoreControllerConfigGlobals puts back, after the test, the package state a
// ControllerConfig reconcile writes.
func restoreControllerConfigGlobals(t *testing.T) {
	t.Helper()
	bucket, directory, secretRef, namespace := dataStorageBucket, dataStorageDirectory,
		controllerConfigSecretRef, controllerConfigNamespace
	doclingSaved, doclingConfig, langchainSaved := doclingClient, doclingClientConfig, langchainClient
	embeddings, apiKey, apiURL, modelID := embeddingModelCredentials, vlmAPIKey, vlmAPIURL, vlmModelID
	vlmPipeline := vlmPipelineCfg.Load()
	ldapClient, ldapConfig, driveConfig := LDAPClient, ldapClientConfig, GoogleDriveControllerCfg
	cacheClient, cacheGeneration := CacheClient, cacheBuiltForGeneration
	s3Client := awsclienthandler.FileStoreS3Client
	destinationFiles := concurrentDestinationFilesCfg.Load()
	t.Cleanup(func() {
		dataStorageBucket, dataStorageDirectory, controllerConfigSecretRef, controllerConfigNamespace =
			bucket, directory, secretRef, namespace
		doclingClient, doclingClientConfig, langchainClient = doclingSaved, doclingConfig, langchainSaved
		embeddingModelCredentials, vlmAPIKey, vlmAPIURL, vlmModelID = embeddings, apiKey, apiURL, modelID
		vlmPipelineCfg.Store(vlmPipeline)
		LDAPClient, ldapClientConfig, GoogleDriveControllerCfg = ldapClient, ldapConfig, driveConfig
		CacheClient, cacheBuiltForGeneration = cacheClient, cacheGeneration
		awsclienthandler.FileStoreS3Client = s3Client
		concurrentDestinationFilesCfg.Store(destinationFiles)
	})
}

// The accounts are checked before the steps that can end the reconcile early, and
// withdrawn when the Secret holding their credentials cannot be read, so one an
// operator withdrew stops being usable even while LDAP keeps failing.
func TestReconcileWithdrawsGoogleDriveAccountsBeforeLDAP(t *testing.T) {
	// Nothing listens on port 1, so opening the LDAP client fails at once.
	unreachableLDAP := &operatorv1alpha1.LDAPConfig{Server: "ldap://127.0.0.1:1"}
	credentialData := map[string][]byte{google.ControllerWorkspaceUser.SecretKey: testUserCredentialJSON}

	tests := []struct {
		name          string
		ldapConfig    *operatorv1alpha1.LDAPConfig
		driveConfig   *operatorv1alpha1.GoogleDriveControllerConfig
		secretData    map[string][]byte
		secretMissing bool
		wantResult    ctrl.Result
		wantCredErr   string
		wantCondition string
	}{
		{
			// Deleting the Secret is a natural way to revoke the account.
			name:          "a controller Secret that cannot be read",
			driveConfig:   workspaceUserConfig(),
			secretMissing: true,
			wantResult:    ctrl.Result{RequeueAfter: 10 * time.Second},
			wantCredErr:   "workspaceUser is not usable",
			wantCondition: reasonAccountCredentialMissing,
		},
		{
			name:          "an account removed from the spec while the Secret cannot be read",
			driveConfig:   &operatorv1alpha1.GoogleDriveControllerConfig{},
			secretMissing: true,
			wantResult:    ctrl.Result{RequeueAfter: 10 * time.Second},
			wantCredErr:   "ControllerConfig declares no workspaceUser",
		},
		{
			name:        "an account removed from the spec while LDAP fails to open",
			ldapConfig:  unreachableLDAP,
			driveConfig: &operatorv1alpha1.GoogleDriveControllerConfig{},
			secretData:  credentialData,
			wantResult:  ctrl.Result{RequeueAfter: 10 * time.Second},
			wantCredErr: "ControllerConfig declares no workspaceUser",
		},
		{
			name:          "a credential removed from the Secret while LDAP fails to open",
			ldapConfig:    unreachableLDAP,
			driveConfig:   workspaceUserConfig(),
			secretData:    map[string][]byte{},
			wantResult:    ctrl.Result{RequeueAfter: 10 * time.Second},
			wantCredErr:   "workspaceUser is not usable",
			wantCondition: reasonAccountCredentialMissing,
		},
		{
			name:        "an account removed from the spec when the reconcile completes",
			driveConfig: &operatorv1alpha1.GoogleDriveControllerConfig{},
			secretData:  credentialData,
			wantCredErr: "ControllerConfig declares no workspaceUser",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			restoreControllerConfigGlobals(t)
			// Set, so the reconcile does not build an S3 client.
			awsclienthandler.FileStoreS3Client = &s3.Client{}
			LDAPClient, ldapClientConfig = nil, ldap.Config{}
			published, err := google.ParseCredential(testUserCredentialJSON, option.AuthorizedUser)
			require.NoError(t, err)
			withPublishedAccounts(t, googleDriveAccounts{
				operatorv1alpha1.CredentialsFromControllerWorkspaceUser: {declared: true, credential: published},
			})

			config := &operatorv1alpha1.ControllerConfig{
				ObjectMeta: metav1.ObjectMeta{
					Name: operatorv1alpha1.ControllerConfigName, Namespace: testDriveNamespace, Generation: 2,
				},
				Spec: operatorv1alpha1.ControllerConfigSpec{
					SecretRef:         testControllerSecret,
					LDAPConfig:        tt.ldapConfig,
					GoogleDriveConfig: tt.driveConfig,
				},
				Status: operatorv1alpha1.ControllerConfigStatus{Conditions: []metav1.Condition{{
					Type:               operatorv1alpha1.GoogleDriveWorkspaceUserCondition,
					Status:             metav1.ConditionTrue,
					Reason:             reasonAccountVerified,
					ObservedGeneration: 1,
				}}},
			}
			secret := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: testControllerSecret, Namespace: testDriveNamespace},
				Data:       tt.secretData,
			}
			if tt.secretMissing {
				secret = nil
			}
			reconciler := &ControllerConfigReconciler{Client: &reconcileClient{config: config, secret: secret}}

			result, err := reconciler.Reconcile(context.Background(),
				ctrl.Request{NamespacedName: client.ObjectKeyFromObject(config)})

			require.NoError(t, err)
			assert.Equal(t, tt.wantResult, result)
			_, err = controllerGoogleDriveCredential(operatorv1alpha1.CredentialsFromControllerWorkspaceUser)
			require.ErrorContains(t, err, tt.wantCredErr)
			condition := meta.FindStatusCondition(config.Status.Conditions,
				operatorv1alpha1.GoogleDriveWorkspaceUserCondition)
			if tt.wantCondition == "" {
				assert.Nil(t, condition, "the condition of an undeclared account must be removed")
				return
			}
			require.NotNil(t, condition)
			assert.Equal(t, metav1.ConditionFalse, condition.Status)
			assert.Equal(t, tt.wantCondition, condition.Reason)
			assert.Equal(t, config.Generation, condition.ObservedGeneration)
		})
	}
}

// A withdrawal whose conditions could not be written is not reported as done.
func TestReconcileReturnsAccountConditionPatchFailure(t *testing.T) {
	restoreControllerConfigGlobals(t)
	published, err := google.ParseCredential(testUserCredentialJSON, option.AuthorizedUser)
	require.NoError(t, err)
	withPublishedAccounts(t, googleDriveAccounts{
		operatorv1alpha1.CredentialsFromControllerWorkspaceUser: {declared: true, credential: published},
	})
	errPatch := errors.New("status patch refused")
	config := &operatorv1alpha1.ControllerConfig{
		ObjectMeta: metav1.ObjectMeta{Name: operatorv1alpha1.ControllerConfigName, Namespace: testDriveNamespace},
		Spec: operatorv1alpha1.ControllerConfigSpec{
			SecretRef:         testControllerSecret,
			GoogleDriveConfig: workspaceUserConfig(),
		},
	}
	reconciler := &ControllerConfigReconciler{Client: &reconcileClient{config: config, statusPatchErr: errPatch}}

	_, err = reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(config)})

	require.ErrorIs(t, err, errPatch)
	require.ErrorContains(t, err, "patching Google Drive account conditions")
	_, err = controllerGoogleDriveCredential(operatorv1alpha1.CredentialsFromControllerWorkspaceUser)
	require.ErrorContains(t, err, "workspaceUser is not usable",
		"the account must be withdrawn even when its condition cannot be written")
}

// The force-reconcile predicate only fires when the label is added, so the
// reconciler removes it once acted on: removing and re-adding the same value
// must refresh the group cache again, and nothing else may.
func TestReconcileForceReconcileRefreshesGroupCache(t *testing.T) {
	const ldapServer = "ldap://ldap.example.com:389"
	forced := map[string]string{controllerutils.ForceReconcileLabel: "true"}

	newReconciler := func(t *testing.T, labels map[string]string) (*ControllerConfigReconciler, *reconcileClient) {
		t.Helper()
		restoreControllerConfigGlobals(t)
		withPublishedAccounts(t, googleDriveAccounts{})
		// Set, so the reconcile neither builds an S3 client nor dials LDAP.
		awsclienthandler.FileStoreS3Client = &s3.Client{}
		LDAPClient, ldapClientConfig = &fakeLDAPClient{}, ldap.Config{Server: ldapServer}
		CacheClient, cacheBuiltForGeneration = nil, 0
		kubeClient := &reconcileClient{
			config: &operatorv1alpha1.ControllerConfig{
				ObjectMeta: metav1.ObjectMeta{
					Name: operatorv1alpha1.ControllerConfigName, Namespace: testDriveNamespace,
					Generation: 2, Labels: maps.Clone(labels),
				},
				Spec: operatorv1alpha1.ControllerConfigSpec{
					SecretRef:  testControllerSecret,
					LDAPConfig: &operatorv1alpha1.LDAPConfig{Server: ldapServer},
				},
			},
			secret: &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: testControllerSecret, Namespace: testDriveNamespace}},
		}
		_, err := setCacheClient(2, false, false)
		require.NoError(t, err)
		return &ControllerConfigReconciler{Client: kubeClient}, kubeClient
	}
	runReconcile := func(t *testing.T, reconciler *ControllerConfigReconciler) error {
		t.Helper()
		_, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{
			Namespace: testDriveNamespace, Name: operatorv1alpha1.ControllerConfigName,
		}})
		return err
	}

	t.Run("each added label refreshes the cache once", func(t *testing.T) {
		reconciler, kubeClient := newReconciler(t, forced)
		initial := CacheClient

		require.NoError(t, runReconcile(t, reconciler))
		forcedOnce := CacheClient
		assert.NotSame(t, initial, forcedOnce, "a force-reconcile must refresh the group cache")
		assert.NotContains(t, kubeClient.config.Labels, controllerutils.ForceReconcileLabel)

		// An account retry or Secret change, with the label gone.
		require.NoError(t, runReconcile(t, reconciler))
		assert.Same(t, forcedOnce, CacheClient, "only a force-reconcile may refresh the cache")

		kubeClient.config.Labels = maps.Clone(forced)
		require.NoError(t, runReconcile(t, reconciler))
		assert.NotSame(t, forcedOnce, CacheClient, "re-adding the same value must refresh the cache again")
		assert.NotContains(t, kubeClient.config.Labels, controllerutils.ForceReconcileLabel)
	})

	t.Run("a label that cannot be removed is retried", func(t *testing.T) {
		reconciler, kubeClient := newReconciler(t, forced)
		errPatch := errors.New("patch refused")
		kubeClient.patchErr = errPatch

		err := runReconcile(t, reconciler)

		require.ErrorIs(t, err, errPatch)
		assert.Equal(t, forced, kubeClient.config.Labels)
	})
}

func TestSetCacheClient(t *testing.T) {
	const builtFor = int64(3)

	tests := []struct {
		name           string
		hasCache       bool
		generation     int64
		forceReconcile bool
		ldapOpened     bool
		wantNewCache   bool
	}{
		{name: "the first reconcile builds a cache", generation: builtFor, wantNewCache: true},
		{name: "an account retry or Secret change keeps the cache", hasCache: true, generation: builtFor},
		{name: "a spec edit builds a new cache", hasCache: true, generation: builtFor + 1, wantNewCache: true},
		{
			name:           "a force-reconcile builds a new cache",
			hasCache:       true,
			generation:     builtFor,
			forceReconcile: true,
			wantNewCache:   true,
		},
		{
			name:         "a reopened LDAP client builds a new cache",
			hasCache:     true,
			generation:   builtFor,
			ldapOpened:   true,
			wantNewCache: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			previousCache, previousGeneration := CacheClient, cacheBuiltForGeneration
			t.Cleanup(func() { CacheClient, cacheBuiltForGeneration = previousCache, previousGeneration })
			CacheClient, cacheBuiltForGeneration = nil, 0
			if tt.hasCache {
				_, err := setCacheClient(builtFor, false, false)
				require.NoError(t, err)
			}
			current := CacheClient

			built, err := setCacheClient(tt.generation, tt.forceReconcile, tt.ldapOpened)

			require.NoError(t, err)
			require.NotNil(t, CacheClient)
			assert.Equal(t, tt.wantNewCache, built)
			assert.Equal(t, tt.generation, cacheBuiltForGeneration)
			if tt.wantNewCache {
				if current != nil {
					assert.NotSame(t, current, CacheClient)
				}
				return
			}
			assert.Same(t, current, CacheClient, "the shared group memberships must survive")
		})
	}
}

// concurrentDestinationFiles reaches the next destination sync without a
// restart, and removing it goes back to the default rather than keeping the last value.
func TestReconcilePublishesConcurrentDestinationFiles(t *testing.T) {
	four := int32(4)
	tests := []struct {
		name       string
		configured *int32
		want       int
	}{
		{name: "a configured value is used", configured: &four, want: 4},
		{name: "an unset value falls back to the default", want: defaultConcurrentDestinationFiles},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			restoreControllerConfigGlobals(t)
			withPublishedAccounts(t, googleDriveAccounts{})
			awsclienthandler.FileStoreS3Client = &s3.Client{}
			// Left by an earlier ControllerConfig revision.
			concurrentDestinationFilesCfg.Store(7)
			config := &operatorv1alpha1.ControllerConfig{
				ObjectMeta: metav1.ObjectMeta{Name: operatorv1alpha1.ControllerConfigName, Namespace: testDriveNamespace},
				Spec: operatorv1alpha1.ControllerConfigSpec{
					SecretRef:                  testControllerSecret,
					ConcurrentDestinationFiles: tt.configured,
				},
			}
			// No Secret, so the reconcile ends early: the value must apply regardless.
			reconciler := &ControllerConfigReconciler{Client: &reconcileClient{config: config}}

			result, err := reconciler.Reconcile(context.Background(),
				ctrl.Request{NamespacedName: client.ObjectKeyFromObject(config)})

			require.NoError(t, err)
			assert.Equal(t, ctrl.Result{RequeueAfter: 10 * time.Second}, result, "the reconcile must have ended early")
			assert.Equal(t, tt.want, concurrentDestinationFiles())
		})
	}
}

// failingGetClient fails every Get with err.
type failingGetClient struct {
	client.Client
	err error
}

func (c *failingGetClient) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return c.err
}

// A ControllerConfig that cannot be read leaves the published value alone.
func TestReconcileKeepsConcurrentDestinationFilesWhenConfigCannotBeRead(t *testing.T) {
	restoreControllerConfigGlobals(t)
	concurrentDestinationFilesCfg.Store(7)
	errGet := errors.New("api server unavailable")
	reconciler := &ControllerConfigReconciler{Client: &failingGetClient{err: errGet}}

	_, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{
		Name: operatorv1alpha1.ControllerConfigName, Namespace: testDriveNamespace,
	}})

	require.ErrorIs(t, err, errGet)
	assert.Equal(t, 7, concurrentDestinationFiles())
}
