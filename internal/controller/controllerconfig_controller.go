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
	"bytes"
	"context"
	"fmt"
	"maps"
	"reflect"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/api/option"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/source"

	operatorv1alpha1 "github.com/redhat-data-and-ai/unstructured-data-controller/api/v1alpha1"
	"github.com/redhat-data-and-ai/unstructured-data-controller/internal/controller/controllerutils"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/awsclienthandler"
	pkgcache "github.com/redhat-data-and-ai/unstructured-data-controller/pkg/cache"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/cache/inmemory"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/docling"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive/google"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive/ldap"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/langchain"
)

type Model string

type ModelCredentials struct {
	Endpoint string
	APIKey   string
}

var modelMap = map[Model]ModelCredentials{
	Model("nomic-embed-text-v1.5"): {
		Endpoint: "NOMIC_ENDPOINT",
		APIKey:   "NOMIC_API_KEY",
	},
	Model("gemini-embedding-2"): {
		Endpoint: "GEMINI_ENDPOINT",
		APIKey:   "GEMINI_API_KEY",
	},
}

var (
	doclingClient             *docling.Client
	audioDoclingClient        *docling.Client
	langchainClient           *langchain.Client
	embeddingModelCredentials = map[Model]ModelCredentials{}
	vlmAPIKey                 string
	vlmAPIURL                 string
	vlmModelID                string
	// Published as one whole value rather than field by field: the document
	// processor reads it from another goroutine, and a piecemeal update could
	// hand it a credential from one revision paired with an endpoint from
	// another.
	vlmPipelineCfg                         atomic.Pointer[vlmPipelineSettings]
	UnstructuredDataPipelineResyncInterval *int
	LDAPClient                             ldap.Client
	CacheClient                            pkgcache.Cache
	GoogleDriveControllerCfg               *operatorv1alpha1.GoogleDriveControllerConfig
	GlobalGoogleClient                     google.GoogleClient
	controllerConfigSecretRef              string
	controllerConfigNamespace              string

	// What each shared client above was last built from, so a reconcile
	// rebuilds it only when that input changes.
	doclingClientConfig      docling.ClientConfig
	audioDoclingClientConfig docling.ClientConfig
	ldapClientConfig         ldap.Config
	cacheBuiltForGeneration  int64
	groupsReaderCredential   []byte
)

// vlmPipelineAPIKeySecretKey is the Secret entry holding the credential for
// the model the vlm pipeline parses with. It must match
// config/samples/unstructured-secret.yaml: a key the controller never finds
// reads as "this endpoint needs no credential" and the request goes out
// unauthenticated.
const vlmPipelineAPIKeySecretKey = "VLM_PIPELINE_API_KEY"

// vlmPipelineSettings is where the vlm pipeline's model is reached. Which
// model it is, and what to ask it for, are spec fields on the
// DocumentProcessor instead, because those change what the parse returns and
// so have to reach the conversion cache key.
//
// apiKey has no CRD field at all: DoclingConfig is copied verbatim into
// ConvertedFileMetadata and shipped downstream, so a credential on a CR would
// be persisted into every converted artifact.
type vlmPipelineSettings struct {
	apiKey string
	apiURL string
}

// configured reports whether the model can be reached. Only the endpoint is
// required: a missing credential fails loudly at the gateway, whereas a
// missing endpoint has docling run its own bundled model and answer 200.
func (s *vlmPipelineSettings) configured() bool {
	return s != nil && s.apiURL != ""
}

// stringValue reads an optional API field, which is nil when unset.
func stringValue(value *string) string {
	if value == nil {
		return ""
	}
	return strings.TrimSpace(*value)
}

// ControllerConfigReconciler reconciles a ControllerConfig object
type ControllerConfigReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=operator.dataverse.redhat.com,namespace=unstructured-controller-namespace,resources=controllerconfigs,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=operator.dataverse.redhat.com,namespace=unstructured-controller-namespace,resources=controllerconfigs/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=operator.dataverse.redhat.com,namespace=unstructured-controller-namespace,resources=controllerconfigs/finalizers,verbs=update

func (r *ControllerConfigReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	logger.Info(fmt.Sprintf("Reconciling controller config %s", req.NamespacedName))

	config := operatorv1alpha1.ControllerConfig{}
	if err := r.Get(ctx, req.NamespacedName, &config); err != nil {
		return ctrl.Result{}, err
	}

	dataStorageBucket = config.Spec.DataStorageBucket
	dataStorageDirectory = config.Spec.DataStorageDirectory
	controllerConfigSecretRef = config.Spec.SecretRef
	controllerConfigNamespace = req.Namespace

	// fetch operator-level secret for filestore + docling credentials
	secret := &corev1.Secret{}
	if config.Spec.SecretRef != "" {
		if err := r.Get(ctx,
			types.NamespacedName{Name: config.Spec.SecretRef, Namespace: req.Namespace}, secret); err != nil {
			logger.Error(err, fmt.Sprintf("error fetching secret %s, retrying in 10 seconds", config.Spec.SecretRef))
			// The controller-level accounts' credentials are in this Secret, so
			// none stays usable while it cannot be read.
			if _, patchErr := r.reconcileGoogleDriveAccounts(ctx, &config, nil); patchErr != nil {
				return ctrl.Result{}, patchErr
			}
			return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
		}
	}

	// initialize docling client
	httpTimeout := 60 * time.Second
	if config.Spec.DoclingHTTPTimeout != nil {
		httpTimeout = time.Duration(*config.Spec.DoclingHTTPTimeout) * time.Second
	}
	doclingConfig := docling.ClientConfig{
		URL:                   config.Spec.DoclingServeURL,
		MaxConcurrentRequests: int64(config.Spec.MaxConcurrentDoclingTasks),
		HTTPTimeout:           httpTimeout,
	}
	if doclingKey := strings.TrimSpace(string(secret.Data["DOCLING_USER_KEY"])); doclingKey != "" {
		doclingConfig.Key = doclingKey
	}
	setDoclingClient(doclingConfig)
	setAudioDoclingClient(recordingClientConfig(config.Spec, doclingConfig))

	// initialize langchain client
	setLangchainClient(int64(config.Spec.MaxConcurrentLangchainTasks))

	logger.Info(fmt.Sprintf("Data storage bucket: %s, Data storage directory: %s", dataStorageBucket, dataStorageDirectory))

	// initialize filestore S3 client
	fileStoreAwsConfig := awsclienthandler.AWSConfig{
		Region:          config.Spec.DataStorageBucketRegion,
		AccessKeyID:     string(secret.Data["FILE_STORE_AWS_ACCESS_KEY_ID"]),
		SecretAccessKey: string(secret.Data["FILE_STORE_AWS_SECRET_ACCESS_KEY"]),
		SessionToken:    string(secret.Data["FILE_STORE_AWS_SESSION_TOKEN"]),
		Endpoint:        config.Spec.DataStorageBucketEndpoint,
	}
	if err := awsclienthandler.NewFileStoreS3ClientFromConfig(ctx, &fileStoreAwsConfig); err != nil {
		return ctrl.Result{}, err
	}
	logger.Info("File store S3 client created ...")

	// embedding model credentials — endpoints from spec, API keys from secret
	endpointFromSpec := map[Model]string{
		Model("nomic-embed-text-v1.5"): config.Spec.NomicEndpoint,
		Model("gemini-embedding-2"):    config.Spec.GeminiEndpoint,
	}
	credentials := make(map[Model]ModelCredentials, len(modelMap))
	for model, secretKeys := range modelMap {
		credentials[model] = ModelCredentials{
			Endpoint: endpointFromSpec[model],
			APIKey:   strings.TrimSpace(string(secret.Data[secretKeys.APIKey])),
		}
	}
	setEmbeddingModelCredentials(credentials)

	// VLM credentials for picture description
	vlmAPIKey = strings.TrimSpace(string(secret.Data["VLM_API_KEY"]))
	vlmAPIURL = strings.TrimSpace(config.Spec.VLMAPIURL)
	vlmModelID = strings.TrimSpace(config.Spec.VLMModelID)

	// Where the vlm pipeline's model is served. Stored as one complete value so
	// no reader can observe a half-applied update.
	vlmPipelineCfg.Store(&vlmPipelineSettings{
		apiKey: strings.TrimSpace(string(secret.Data[vlmPipelineAPIKeySecretKey])),
		apiURL: stringValue(config.Spec.VLMPipelineAPIURL),
	})

	// A failed account goes on its own condition and never fails the reconcile:
	// the rest of the config is still good for every other pipeline. Checked
	// before the steps below that can return early, so a removed or replaced
	// account never stays usable while one of them keeps failing.
	accountChecks, err := r.reconcileGoogleDriveAccounts(ctx, &config, secret.Data)
	if err != nil {
		return ctrl.Result{}, err
	}

	// initialize LDAP client and cache if configured
	if config.Spec.LDAPConfig != nil && config.Spec.LDAPConfig.Server != "" {
		ldapCfg := *config.Spec.LDAPConfig

		// fetch LDAP password from secret if provided
		ldapPassword := string(secret.Data["LDAP_PASSWORD"])

		ldapOpened, err := openLDAPClient(ldap.Config{
			Server:           ldapCfg.Server,
			GroupDN:          ldapCfg.GroupDN,
			UserDN:           ldapCfg.UserDN,
			BaseUserDN:       ldapCfg.BaseUserDN,
			UserSearchFilter: ldapCfg.UserSearchFilter,
			EmailAttribute:   ldapCfg.EmailAttribute,
			Attributes:       ldapCfg.Attributes,
			BindUserName:     ldapCfg.BindUserName,
			BindPassword:     ldapPassword,
		}, ldap.InitLDAP)
		if err != nil {
			logger.Error(err, "failed to initialize LDAP client, will retry")
			return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
		}

		_, forceReconcile := config.Labels[controllerutils.ForceReconcileLabel]
		cacheBuilt, err := setCacheClient(config.Generation, forceReconcile, ldapOpened)
		if err != nil {
			return ctrl.Result{}, err
		}
		if cacheBuilt {
			logger.Info("LDAP client and cache initialized")
		}
		if forceReconcile {
			if err := r.removeForceReconcileLabel(ctx, &config); err != nil {
				return ctrl.Result{}, err
			}
		}
	}

	GoogleDriveControllerCfg = config.Spec.GoogleDriveConfig

	if credJSON, ok := secret.Data["GROUPS_READER_GOOGLE_SERVICE_ACCOUNT_JSON"]; ok {
		groupsReaderBuilt, err := setGroupsReaderClient(ctx, credJSON)
		if err != nil {
			logger.Error(err, "failed to create global Google client for group resolution")
			return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
		}
		if groupsReaderBuilt {
			logger.Info("Global Google client initialized for group membership resolution")
		}
	}

	if config.Spec.UnstructuredDataPipelineResyncInterval != nil {
		UnstructuredDataPipelineResyncInterval = config.Spec.UnstructuredDataPipelineResyncInterval
		logger.Info("setting unstructured data pipeline resync interval", "minutes", *UnstructuredDataPipelineResyncInterval)
	}

	if config.Status.LastAppliedGeneration == config.Generation && config.IsHealthy() {
		logger.Info("config already reconciled for current generation, skipping status update")
	} else {
		config.UpdateStatus(nil)
		if err := r.Status().Update(ctx, &config); err != nil {
			return ctrl.Result{}, err
		}
		logger.Info("successfully updated controllerConfig CR status", "status", config.Status)
	}

	return ctrl.Result{RequeueAfter: googleDriveAccountsRetryAfter(accountChecks)}, nil
}

// reconcileGoogleDriveAccounts checks the controller-level Google Drive accounts
// against secretData, publishes the result to SourceCrawlers and records it on
// the ControllerConfig.
func (r *ControllerConfigReconciler) reconcileGoogleDriveAccounts(
	ctx context.Context, config *operatorv1alpha1.ControllerConfig, secretData map[string][]byte,
) ([]googleDriveAccountCheck, error) {
	logger := log.FromContext(ctx)
	accountChecks := verifyGoogleDriveAccounts(ctx, config.Spec.GoogleDriveConfig, secretData,
		probeGoogleAccount(googleDriveMaxRetries(config.Spec.GoogleDriveConfig)))
	publishGoogleDriveAccounts(accountChecks)
	for _, check := range accountChecks {
		if check.account.declared {
			logger.Info("checked controller-level Google Drive account",
				"account", check.source.ControllerAccountField(), "reason", check.condition.Reason)
		}
	}
	// Patched on every reconcile, so an account condition that changed is
	// written even when the config itself was already up to date.
	if err := controllerutils.StatusPatch(ctx, r.Client, config, func() {
		setGoogleDriveAccountConditions(config, accountChecks)
	}); err != nil {
		return nil, fmt.Errorf("patching Google Drive account conditions: %w", err)
	}
	return accountChecks, nil
}

// removeForceReconcileLabel removes the force-reconcile label once the reconcile
// has acted on it. The label's predicate only fires when the label is added, so
// this makes adding it again a fresh request.
func (r *ControllerConfigReconciler) removeForceReconcileLabel(
	ctx context.Context, config *operatorv1alpha1.ControllerConfig,
) error {
	patch := client.MergeFrom(config.DeepCopy())
	delete(config.Labels, controllerutils.ForceReconcileLabel)
	if err := r.Patch(ctx, config, patch); err != nil {
		return fmt.Errorf("removing the %s label: %w", controllerutils.ForceReconcileLabel, err)
	}
	return nil
}

// googleDriveMaxRetries is the retry budget for Google API calls, as the
// SourceCrawler reads it.
func googleDriveMaxRetries(driveConfig *operatorv1alpha1.GoogleDriveControllerConfig) int {
	if driveConfig == nil || driveConfig.MaxRetries == 0 {
		return 3
	}
	return driveConfig.MaxRetries
}

// recordingClientConfig is the client for recordings, or a zero config when
// they share the document service. The key is the same one: both services
// read DOCLING_USER_KEY.
func recordingClientConfig(spec operatorv1alpha1.ControllerConfigSpec, document docling.ClientConfig) docling.ClientConfig {
	audioURL := strings.TrimSpace(spec.AudioDoclingServeURL)
	if audioURL == "" {
		return docling.ClientConfig{}
	}
	return docling.ClientConfig{
		URL:                   audioURL,
		Key:                   document.Key,
		MaxConcurrentRequests: int64(spec.AudioDoclingTaskLimit()),
		HTTPTimeout:           document.HTTPTimeout,
	}
}

// setDoclingClient sets doclingClient, keeping the current one while its
// configuration is unchanged. Tasks in flight hold slots on that client's
// semaphore, so a new client would let docling run more than its limit.
func setDoclingClient(cfg docling.ClientConfig) {
	if doclingClient != nil && cfg == doclingClientConfig {
		return
	}
	doclingClientConfig = cfg
	doclingClient = docling.NewClientFromURL(&cfg)
}

// setAudioDoclingClient sets the recording client. A zero URL clears it, and
// recordings then use the document client. An unchanged configuration keeps
// the client so in-flight recordings hold their semaphore slots.
func setAudioDoclingClient(cfg docling.ClientConfig) {
	if strings.TrimSpace(cfg.URL) == "" {
		audioDoclingClient = nil
		audioDoclingClientConfig = docling.ClientConfig{}
		return
	}
	if audioDoclingClient != nil && cfg == audioDoclingClientConfig {
		return
	}
	audioDoclingClientConfig = cfg
	audioDoclingClient = docling.NewClientFromURL(&cfg)
}

// setLangchainClient sets langchainClient, keeping the current one while its
// limit is unchanged, for the same reason as setDoclingClient.
func setLangchainClient(maxConcurrentRequests int64) {
	if langchainClient != nil && langchainClient.ClientConfig.MaxConcurrentRequests == maxConcurrentRequests {
		return
	}
	langchainClient = langchain.NewClient(langchain.ClientConfig{MaxConcurrentRequests: maxConcurrentRequests})
}

// setEmbeddingModelCredentials replaces embeddingModelCredentials when they
// change. It swaps in the new map instead of writing into the current one,
// because the embeddings reconciler reads it concurrently and a concurrent map
// write crashes the process.
func setEmbeddingModelCredentials(credentials map[Model]ModelCredentials) {
	if maps.Equal(credentials, embeddingModelCredentials) {
		return
	}
	embeddingModelCredentials = credentials
}

// openLDAPClient sets LDAPClient, reusing the open client while its
// configuration is unchanged, and reports whether it opened a new one.
// Replaced clients stay open for the crawls still holding them, so reopening on
// every reconcile would leak a connection per Google Drive account retry.
func openLDAPClient(cfg ldap.Config, initLDAP func(ldap.Config) (ldap.Client, error)) (bool, error) {
	if LDAPClient != nil && reflect.DeepEqual(cfg, ldapClientConfig) {
		return false, nil
	}
	ldapClient, err := initLDAP(cfg)
	if err != nil {
		return false, fmt.Errorf("opening LDAP client: %w", err)
	}
	LDAPClient = ldapClient
	ldapClientConfig = cfg
	return true, nil
}

// setCacheClient builds a new CacheClient when LDAP reopened, the config was
// edited or a force-reconcile was requested, and reports whether it did. Group
// memberships are cached with no expiry, so an edit or force-reconcile is how an
// admin refreshes them; account retries and Secret changes keep the shared cache.
func setCacheClient(generation int64, forceReconcile, ldapOpened bool) (bool, error) {
	if !ldapOpened && !forceReconcile && CacheClient != nil && generation == cacheBuiltForGeneration {
		return false, nil
	}
	cacheClient, err := pkgcache.New(&pkgcache.Config{
		Driver: pkgcache.DriverMemory,
		InMemory: &inmemory.Config{
			DefaultExpiration: -1,
			CleanupInterval:   -1,
		},
	})
	if err != nil {
		return false, fmt.Errorf("failed to create cache client: %w", err)
	}
	CacheClient = cacheClient
	cacheBuiltForGeneration = generation
	return true, nil
}

// setGroupsReaderClient sets GlobalGoogleClient, keeping the current one while
// its key is unchanged, and reports whether it built a new one.
func setGroupsReaderClient(ctx context.Context, credentialsJSON []byte) (bool, error) {
	if GlobalGoogleClient != nil && bytes.Equal(credentialsJSON, groupsReaderCredential) {
		return false, nil
	}
	groupsClient, err := newGroupsReaderClient(ctx, credentialsJSON)
	if err != nil {
		return false, err
	}
	GlobalGoogleClient = groupsClient
	groupsReaderCredential = credentialsJSON
	return true, nil
}

// newGroupsReaderClient builds the client that expands Google groups. It has to
// be a service account, because only those get the Cloud Identity scope.
func newGroupsReaderClient(ctx context.Context, credentialsJSON []byte) (google.GoogleClient, error) {
	credential, err := google.ParseCredential(credentialsJSON, option.ServiceAccount)
	if err != nil {
		return nil, fmt.Errorf("groups reader credential: %w", err)
	}
	groupsClient, err := google.NewClientFromCredential(ctx, credential)
	if err != nil {
		return nil, fmt.Errorf("groups reader client: %w", err)
	}
	return groupsClient, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *ControllerConfigReconciler) SetupWithManager(mgr ctrl.Manager) error {
	labelPredicate := controllerutils.ForceReconcilePredicate()
	return ctrl.NewControllerManagedBy(mgr).
		// On For() rather than WithEventFilter, which would also gate the watches
		// below: a Secret's data change does not bump its generation.
		For(&operatorv1alpha1.ControllerConfig{},
			builder.WithPredicates(predicate.Or(predicate.GenerationChangedPredicate{}, labelPredicate))).
		Watches(&corev1.Secret{},
			handler.EnqueueRequestsFromMapFunc(r.controllerConfigsForSecret),
			builder.WithPredicates(predicate.ResourceVersionChangedPredicate{})).
		WatchesRawSource(source.Channel(googleDriveAccountRecheck, &handler.EnqueueRequestForObject{})).
		Named("controllerconfig").
		Complete(r)
}
