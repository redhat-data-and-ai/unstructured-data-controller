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
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/aws/aws-sdk-go-v2/service/sqs"
	operatorv1alpha1 "github.com/redhat-data-and-ai/unstructured-data-controller/api/v1alpha1"
	"github.com/redhat-data-and-ai/unstructured-data-controller/internal/controller/controllerutils"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/awsclienthandler"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/filestore"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive/google"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gitclient"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gitlab"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/pathfilter"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/unstructured"
)

const (
	SourceCrawlerControllerName  = "SourceCrawler"
	defaultCrawlerResyncInterval = 2 * time.Minute
	defaultGitPollInterval       = 5 * time.Minute
)

// SourceCrawlerReconciler reconciles a SourceCrawler object
type SourceCrawlerReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=operator.dataverse.redhat.com,namespace=unstructured-controller-namespace,resources=sourcecrawlers,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=operator.dataverse.redhat.com,namespace=unstructured-controller-namespace,resources=sourcecrawlers/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=operator.dataverse.redhat.com,namespace=unstructured-controller-namespace,resources=sourcecrawlers/finalizers,verbs=update
// +kubebuilder:rbac:groups="",namespace=unstructured-controller-namespace,resources=secrets,verbs=get;list;watch

func (r *SourceCrawlerReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	logger.Info("reconciling", "controller", SourceCrawlerControllerName)

	isHealthy, err := IsConfigCRHealthy(ctx, r.Client, req.Namespace)
	if err != nil {
		logger.Error(err, "failed to check if ControllerConfig CR is healthy")
		return ctrl.Result{}, err
	}
	if !isHealthy {
		logger.Info("ControllerConfig CR is not ready yet, will try again in a bit ...")
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}

	sourceCrawlerCR := &operatorv1alpha1.SourceCrawler{}
	if err := r.Get(ctx, req.NamespacedName, sourceCrawlerCR); err != nil {
		logger.Error(err, "failed to get SourceCrawler CR")
		return ctrl.Result{}, err
	}

	if err := controllerutils.StatusPatch(ctx, r.Client, sourceCrawlerCR, func() {
		sourceCrawlerCR.SetWaiting()
	}); err != nil {
		logger.Error(err, "failed to update SourceCrawler CR status")
		return ctrl.Result{}, err
	}

	fs, err := filestore.New(ctx, dataStorageDirectory, dataStorageBucket)
	if err != nil {
		if IsAWSClientNotInitializedError(err) {
			logger.Info("ControllerConfig has not initialized AWS clients yet, will try again in a bit ...")
			return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
		}
		return ctrl.Result{}, r.handleError(ctx, sourceCrawlerCR, fmt.Errorf("failed to create filestore: %w", err))
	}
	parentPipeline, err := controllerutils.ParentPipelineNameFromOwnerReference(sourceCrawlerCR)
	if err != nil {
		return ctrl.Result{}, r.handleError(ctx, sourceCrawlerCR, err)
	}
	sourceCrawlerConfig := sourceCrawlerCR.Spec.SourceCrawlerConfig
	outputDir := unstructured.StagePath(parentPipeline, sourceCrawlerCR.Spec.StageName)

	var source unstructured.DataSource
	switch sourceCrawlerConfig.Type {
	case operatorv1alpha1.TypeS3:
		sourceAWSConfig, err := controllerutils.AWSConfigFromSecret(ctx, r.Client, sourceCrawlerCR.Spec.SecretRef, sourceCrawlerCR.Namespace, "SOURCE_S3_")
		if err != nil {
			return ctrl.Result{}, r.handleError(ctx, sourceCrawlerCR, fmt.Errorf("failed to get source credentials: %w", err))
		}
		sourceS3Client, err := awsclienthandler.NewS3Client(ctx, sourceAWSConfig)
		if err != nil {
			return ctrl.Result{}, r.handleError(ctx, sourceCrawlerCR, fmt.Errorf("failed to create source S3 client: %w", err))
		}
		source = &unstructured.S3BucketSource{
			S3Client:  sourceS3Client,
			Bucket:    sourceCrawlerConfig.S3Config.Bucket,
			Prefix:    sourceCrawlerConfig.S3Config.Prefix,
			OutputDir: outputDir,
		}

	case operatorv1alpha1.TypeGoogleDrive:
		gdriveSource, err := r.buildGDriveSource(ctx, sourceCrawlerCR, sourceCrawlerConfig.GoogleDriveConfig, outputDir)
		if err != nil {
			return ctrl.Result{}, r.handleError(ctx, sourceCrawlerCR, err)
		}
		// Close releases HTTP connection pools after each reconcile. If TLS
		// re-establishment becomes a performance bottleneck, switch to caching
		// the Google client per pipeline (keyed by secret resourceVersion).
		defer gdriveSource.Close()
		source = gdriveSource

	case operatorv1alpha1.TypeGit:
		storedFiles, repoStatus, err := r.buildAndSyncGitRepos(ctx, sourceCrawlerCR, sourceCrawlerConfig.GitConfig, outputDir, fs)
		if err != nil {
			if patchErr := controllerutils.StatusPatch(ctx, r.Client, sourceCrawlerCR, func() {
				sourceCrawlerCR.Status.GitRepoStatus = repoStatus
			}); patchErr != nil {
				logger.Error(patchErr, "failed to update SourceCrawler CR status with git repo status")
			}
			return ctrl.Result{}, r.handleError(ctx, sourceCrawlerCR, err)
		}

		successMessage := fmt.Sprintf("successfully reconciled source crawler: %s", sourceCrawlerCR.Name)
		if err := controllerutils.StatusPatch(ctx, r.Client, sourceCrawlerCR, func() {
			sourceCrawlerCR.Status.FilesProcessed += int64(len(storedFiles))
			sourceCrawlerCR.Status.GitRepoStatus = repoStatus
			sourceCrawlerCR.UpdateStatus(successMessage, nil)
		}); err != nil {
			logger.Error(err, "failed to update SourceCrawler CR status")
			return ctrl.Result{}, r.handleError(ctx, sourceCrawlerCR, err)
		}

		interval := defaultGitPollInterval
		if sourceCrawlerConfig.GitConfig.PollInterval != nil && sourceCrawlerConfig.GitConfig.PollInterval.Duration > 0 {
			interval = sourceCrawlerConfig.GitConfig.PollInterval.Duration
		}
		if interval < defaultGitPollInterval {
			interval = defaultGitPollInterval
		}
		return ctrl.Result{RequeueAfter: interval}, nil

	default:
		return ctrl.Result{}, r.handleError(ctx, sourceCrawlerCR, fmt.Errorf("unsupported source type: %s", sourceCrawlerConfig.Type))
	}

	storedFiles, err := source.SyncFilesToFilestore(ctx, fs)
	storedCount := int64(len(storedFiles))

	var gdriveStatus []operatorv1alpha1.GDriveFolderStatus
	if gds, ok := source.(*unstructured.GDriveSource); ok {
		gdriveStatus = buildGDriveStatus(gds, sourceCrawlerConfig.GoogleDriveConfig)
		// Item records change without any file content changing, and the
		// DestinationSyncer only wakes when FilesProcessed moves.
		storedCount += int64(gds.MetadataWritten)
	}

	if err != nil {
		if patchErr := controllerutils.StatusPatch(ctx, r.Client, sourceCrawlerCR, func() {
			sourceCrawlerCR.Status.FilesProcessed += storedCount
			sourceCrawlerCR.Status.GDriveStatus = gdriveStatus
		}); patchErr != nil {
			logger.Error(patchErr, "failed to update SourceCrawler CR status with gdrive status")
		}
		return ctrl.Result{}, r.handleError(ctx, sourceCrawlerCR, fmt.Errorf("failed to store files to filestore: %w", err))
	}
	logger.Info("successfully stored files to filestore", "count", len(storedFiles))

	successMessage := fmt.Sprintf("successfully reconciled source crawler: %s", sourceCrawlerCR.Name)
	if err := controllerutils.StatusPatch(ctx, r.Client, sourceCrawlerCR, func() {
		sourceCrawlerCR.Status.FilesProcessed += storedCount
		sourceCrawlerCR.Status.GDriveStatus = gdriveStatus
		sourceCrawlerCR.UpdateStatus(successMessage, nil)
	}); err != nil {
		logger.Error(err, "failed to update SourceCrawler CR status")
		return ctrl.Result{}, r.handleError(ctx, sourceCrawlerCR, err)
	}

	// determine requeue strategy
	if sourceCrawlerConfig.Type == operatorv1alpha1.TypeS3 {
		sqsQueueURL := sourceCrawlerConfig.S3Config.SQSQueueURL
		if sqsQueueURL != "" {
			sourceAWSConfig, err := controllerutils.AWSConfigFromSecret(ctx, r.Client, sourceCrawlerCR.Spec.SecretRef, sourceCrawlerCR.Namespace, "SOURCE_S3_")
			if err != nil {
				return ctrl.Result{}, r.handleError(ctx, sourceCrawlerCR, fmt.Errorf("failed to get source credentials for SQS: %w", err))
			}
			sqsClient, err := awsclienthandler.NewSQSClientFromConfig(ctx, sourceAWSConfig)
			if err != nil {
				return ctrl.Result{}, r.handleError(ctx, sourceCrawlerCR, fmt.Errorf("failed to create SQS client: %w", err))
			}
			return handleSQSWakeUp(ctx, sqsClient, sqsQueueURL, sourceCrawlerConfig.S3Config.Bucket, sourceCrawlerConfig.S3Config.Prefix), nil
		}
	}
	return ctrl.Result{RequeueAfter: defaultCrawlerResyncInterval}, nil
}

func handleSQSWakeUp(ctx context.Context, sqsClient *sqs.Client, queueURL, bucket, prefix string) ctrl.Result {
	logger := log.FromContext(ctx)

	// DrainSQSQueue long-polls (up to 20s), so it blocks until messages
	// arrive or the timeout expires — no separate poll interval needed.
	hasMessages, err := awsclienthandler.DrainSQSQueue(ctx, sqsClient, queueURL, bucket, prefix)
	if err != nil {
		logger.Error(err, "failed to drain SQS queue")
		return ctrl.Result{Requeue: true}
	}

	if hasMessages {
		logger.Info("SQS messages received, requeuing immediately for state diff")
	}

	// requeue immediately — the long poll inside DrainSQSQueue is the wait
	return ctrl.Result{Requeue: true}
}

func (r *SourceCrawlerReconciler) buildGDriveSource(
	ctx context.Context,
	sourceCrawlerCR *operatorv1alpha1.SourceCrawler,
	gdriveConfig *operatorv1alpha1.GoogleDriveConfig,
	outputDir string,
) (*unstructured.GDriveSource, error) {
	if gdriveConfig == nil {
		return nil, errors.New("gdriveConfig is required when source type is gdrive")
	}

	ctrlConfig := GoogleDriveControllerCfg
	if ctrlConfig == nil {
		return nil, errors.New("googleDriveConfig is not set in ControllerConfig")
	}

	if LDAPClient == nil {
		return nil, errors.New("LDAP client not initialized in ControllerConfig")
	}
	if CacheClient == nil {
		return nil, errors.New("cache client not initialized in ControllerConfig")
	}

	if GlobalGoogleClient == nil {
		return nil, errors.New("global Google client for group resolution not initialized in ControllerConfig")
	}

	maxRetries := ctrlConfig.MaxRetries
	if maxRetries == 0 {
		maxRetries = 3
	}
	concurrentFolders := ctrlConfig.ConcurrentFolders
	if concurrentFolders == 0 {
		concurrentFolders = 5
	}
	concurrentDownloads := ctrlConfig.ConcurrentDownloads
	if concurrentDownloads == 0 {
		concurrentDownloads = 10
	}

	folderIDs := make([]string, 0, len(gdriveConfig.Folders))
	for _, f := range gdriveConfig.Folders {
		id, err := gdrive.FolderIDFromURL(f.URL)
		if err != nil {
			return nil, fmt.Errorf("invalid Google Drive folder URL %q: %w", f.URL, err)
		}
		folderIDs = append(folderIDs, id)
	}
	skipFolderNames := make([]string, len(gdriveConfig.SkipFolders))
	for i, s := range gdriveConfig.SkipFolders {
		skipFolderNames[i] = s.Pattern
	}

	credentialsSource := gdriveConfig.CredentialsSource()
	credential, err := r.googleDriveCredential(ctx, sourceCrawlerCR, credentialsSource)
	if err != nil {
		return nil, fmt.Errorf("failed to get gdrive credentials: %w", err)
	}

	googleClient, err := google.NewClientFromCredential(ctx, credential)
	if err != nil {
		return nil, fmt.Errorf("failed to create google client: %w", err)
	}

	// Asking Drive also proves the token works before the crawl starts, where a
	// rejected one would only show as every folder being unreachable.
	accountEmail, err := withAccountProbeTimeout(ctx, func(probeCtx context.Context) (string, error) {
		return googleClient.AccountEmail(probeCtx, maxRetries)
	})
	if err != nil {
		googleClient.Close()
		return nil, googleDriveAccountError(sourceCrawlerCR.Namespace, credentialsSource, err)
	}

	gdriveClient, err := gdrive.NewClient(googleClient, GlobalGoogleClient, LDAPClient, CacheClient, accountEmail)
	if err != nil {
		googleClient.Close()
		return nil, fmt.Errorf("failed to create gdrive client: %w", err)
	}

	return &unstructured.GDriveSource{
		GDriveClient:        gdriveClient,
		FolderIDs:           folderIDs,
		SkipFolderNames:     skipFolderNames,
		MaxRetries:          maxRetries,
		ConcurrentFolders:   concurrentFolders,
		ConcurrentDownloads: concurrentDownloads,
		OutputDir:           outputDir,
	}, nil
}

// googleDriveCredential returns exactly the credential credentialsFrom names;
// no other is ever tried.
func (r *SourceCrawlerReconciler) googleDriveCredential(
	ctx context.Context,
	sourceCrawlerCR *operatorv1alpha1.SourceCrawler,
	credentialsSource operatorv1alpha1.GoogleDriveCredentialsSource,
) (*google.Credential, error) {
	if credentialsSource.IsControllerAccount() {
		return controllerGoogleDriveCredential(credentialsSource)
	}
	if credentialsSource != operatorv1alpha1.CredentialsFromPipelineSecret {
		return nil, fmt.Errorf("unsupported credentialsFrom %q", credentialsSource)
	}
	return controllerutils.GDriveCredentialFromSecret(ctx, r.Client, sourceCrawlerCR.Spec.SecretRef, sourceCrawlerCR.Namespace)
}

// googleDriveAccountError explains why the crawl's account could not be used.
// When Google rejects a controller-level account, it also asks ControllerConfig
// to re-check it, so the account's condition reports the rejection.
func googleDriveAccountError(
	namespace string, credentialsSource operatorv1alpha1.GoogleDriveCredentialsSource, err error,
) error {
	if google.IsTokenRejected(err) && credentialsSource.IsControllerAccount() {
		requestGoogleDriveAccountRecheck(namespace)
		return fmt.Errorf("the ControllerConfig %s credential was rejected by Google and has to be minted again: %w",
			credentialsSource.ControllerAccountField(), err)
	}
	return fmt.Errorf("failed to resolve the Google account the crawl acts as: %w", err)
}

func buildGDriveStatus(gds *unstructured.GDriveSource, gdriveConfig *operatorv1alpha1.GoogleDriveConfig) []operatorv1alpha1.GDriveFolderStatus {
	failedMap := make(map[string]string, len(gds.FailedRootFolders))
	for _, f := range gds.FailedRootFolders {
		failedMap[f.FolderID] = f.Error
	}
	result := make([]operatorv1alpha1.GDriveFolderStatus, 0, len(gdriveConfig.Folders))
	for i, f := range gdriveConfig.Folders {
		folderID := gds.FolderIDs[i]
		status := operatorv1alpha1.GDriveFolderStatus{
			URL: f.URL,
		}
		if errMsg, failed := failedMap[folderID]; failed {
			status.Error = errMsg
		}
		result = append(result, status)
	}
	return result
}

func (r *SourceCrawlerReconciler) buildAndSyncGitRepos(
	ctx context.Context,
	sourceCrawlerCR *operatorv1alpha1.SourceCrawler,
	gitConfig *operatorv1alpha1.GitConfig,
	outputDir string,
	fs *filestore.FileStore,
) ([]unstructured.RawFileMetadata, []operatorv1alpha1.GitRepoStatus, error) {
	logger := log.FromContext(ctx)

	if gitConfig == nil {
		return nil, nil, errors.New("gitConfig is required when source type is git")
	}

	var token string
	if gitConfig.Provider != "" {
		var err error
		token, err = controllerutils.GitTokenFromSecret(
			ctx, r.Client, sourceCrawlerCR.Spec.SecretRef, sourceCrawlerCR.Namespace, gitConfig.Provider)
		if err != nil || token == "" {
			logger.Info("pipeline secret does not contain git token, trying controller config secret")
			token, err = controllerutils.GitTokenFromSecret(
				ctx, r.Client, controllerConfigSecretRef, controllerConfigNamespace, gitConfig.Provider)
			if err != nil {
				return nil, nil, fmt.Errorf("failed to get git credentials from both pipeline and controller config secrets: %w", err)
			}
		}
	}

	prevStatusMap := make(map[string]operatorv1alpha1.GitRepoStatus)
	for _, rs := range sourceCrawlerCR.Status.GitRepoStatus {
		prevStatusMap[rs.Repo] = rs
	}

	var allStoredFiles []unstructured.RawFileMetadata
	repoStatus := make([]operatorv1alpha1.GitRepoStatus, 0, len(gitConfig.Repos))
	var repoErrors []string

	for _, repo := range gitConfig.Repos {
		revision := repo.Revision
		if revision == "" {
			revision = "main"
		}

		gitClient := gitclient.NewClient(repo.Repo, revision, token, gitConfig.Provider)

		currentHash, err := gitClient.CommitSHA(ctx)
		if err != nil {
			logger.Error(err, "failed to check git HEAD", "repo", repo.Repo)
			repoStatus = append(repoStatus, operatorv1alpha1.GitRepoStatus{
				Repo:      repo.Repo,
				CommitSHA: prevStatusMap[repo.Repo].CommitSHA,
				Error:     err.Error(),
			})
			repoErrors = append(repoErrors, fmt.Sprintf("%s: %v", repo.Repo, err))
			continue
		}

		slug := repo.Name
		repoOutputDir := path.Join(outputDir, slug)

		configHash := gitRepoConfigHash(repo)
		prevRepo := prevStatusMap[repo.Repo]
		if currentHash == prevRepo.CommitSHA && configHash == prevRepo.ConfigHash {
			files, listErr := fs.ListFilesInPath(ctx, repoOutputDir)
			if listErr == nil && len(files) > 0 {
				logger.Info("git HEAD and config unchanged, skipping clone", "repo", repo.Repo, "revision", revision, "hash", currentHash)
				repoStatus = append(repoStatus, operatorv1alpha1.GitRepoStatus{
					Repo:       repo.Repo,
					CommitSHA:  currentHash,
					ConfigHash: configHash,
				})
				continue
			}
			logger.Info("git HEAD unchanged but filestore empty, will re-sync", "repo", repo.Repo, "revision", revision)
		}

		logger.Info("git HEAD changed, cloning", "repo", repo.Repo,
			"revision", revision, "previousHash", prevRepo.CommitSHA, "currentHash", currentHash)

		filter, err := pathfilter.New(repo.Paths)
		if err != nil {
			logger.Error(err, "invalid path rules", "repo", repo.Repo)
			repoStatus = append(repoStatus, operatorv1alpha1.GitRepoStatus{
				Repo:       repo.Repo,
				ConfigHash: configHash,
				Error:      fmt.Sprintf("invalid path rules: %v", err),
			})
			repoErrors = append(repoErrors, fmt.Sprintf("%s: %v", repo.Repo, err))
			continue
		}

		gitSource := &unstructured.GitSource{
			GitClient:   gitClient,
			Filter:      filter,
			FileFormats: repo.FileFormats,
			OutputDir:   repoOutputDir,
			CommitSHA:   currentHash,
		}

		storedFiles, syncErr := gitSource.SyncFilesToFilestore(ctx, fs)
		allStoredFiles = append(allStoredFiles, storedFiles...)
		if syncErr != nil {
			logger.Error(syncErr, "partial sync failure for git repo", "repo", repo.Repo, "filesStored", len(storedFiles))
			repoStatus = append(repoStatus, operatorv1alpha1.GitRepoStatus{
				Repo:       repo.Repo,
				CommitSHA:  currentHash,
				ConfigHash: configHash,
				Error:      fmt.Sprintf("sync partially failed: %v", syncErr),
			})
			repoErrors = append(repoErrors, fmt.Sprintf("%s: %v", repo.Repo, syncErr))
			continue
		}

		logger.Info("successfully synced git repo", "repo", repo.Repo, "files", len(storedFiles))
		repoStatus = append(repoStatus, operatorv1alpha1.GitRepoStatus{
			Repo:       repo.Repo,
			CommitSHA:  currentHash,
			ConfigHash: configHash,
		})
	}

	// Sync project permissions for all repos. Members can change independently
	// of commits, so this runs on every reconcile regardless of commit SHA.
	// It uses the same token as git clone, which needs the read_api scope.
	if gitConfig.Provider == operatorv1alpha1.GitProviderGitLab && token != "" {
		fetchMembers := func(fetchCtx context.Context, repoURL string) ([]gitlab.Permission, error) {
			return gitlab.GetProjectMembersForRepo(fetchCtx, token, repoURL)
		}
		storedPermissions, failures := syncAllGitLabPermissions(ctx, fetchMembers, gitConfig.Repos, outputDir, fs)
		allStoredFiles = append(allStoredFiles, storedPermissions...)
		recordPermissionFailures(repoStatus, failures)
		gcOrphanedGitPermissions(ctx, outputDir, gitConfig.Repos, fs)
	}

	if len(repoErrors) == len(gitConfig.Repos) {
		return allStoredFiles, repoStatus, fmt.Errorf("all git repos failed: %s", strings.Join(repoErrors, "; "))
	}

	return allStoredFiles, repoStatus, nil
}

func gitRepoConfigHash(repo operatorv1alpha1.GitRepo) string {
	h := sha256.New()
	_, _ = h.Write([]byte(repo.Revision))
	_, _ = h.Write([]byte{0})
	for _, p := range repo.Paths {
		_, _ = h.Write([]byte(p))
		_, _ = h.Write([]byte{0})
	}
	for _, f := range repo.FileFormats {
		_, _ = h.Write([]byte(f))
		_, _ = h.Write([]byte{0})
	}
	return fmt.Sprintf("%x", h.Sum(nil))[:16]
}

// permissionStore is the part of the filestore that permission sync needs.
type permissionStore interface {
	Retrieve(ctx context.Context, filePath string) ([]byte, error)
	Store(ctx context.Context, filePath string, data []byte) error
}

// fetchMembersFunc returns the members of the repository at repoURL.
type fetchMembersFunc func(ctx context.Context, repoURL string) ([]gitlab.Permission, error)

// syncAllGitLabPermissions fetches and stores project members for each repo.
// It returns the permission files whose content changed, so the caller can
// include them in FilesProcessed and trigger the DestinationSyncer, and the
// failures keyed by repo URL. A failed repo keeps its previous permission file
// and does not fail the reconcile, since file sync is separate; the next poll
// retries it.
func syncAllGitLabPermissions(
	ctx context.Context,
	fetchMembers fetchMembersFunc,
	repos []operatorv1alpha1.GitRepo,
	outputDir string,
	store permissionStore,
) ([]unstructured.RawFileMetadata, map[string]error) {
	logger := log.FromContext(ctx)
	var storedPermissions []unstructured.RawFileMetadata
	failures := make(map[string]error)

	for _, repo := range repos {
		permissions, err := fetchMembers(ctx, repo.Repo)
		if err != nil {
			logger.Error(err, "failed to fetch GitLab project members", "repo", repo.Repo)
			failures[repo.Repo] = fmt.Errorf("fetching GitLab project members: %w", err)
			continue
		}

		permissionsData, err := json.Marshal(permissions)
		if err != nil {
			logger.Error(err, "failed to marshal GitLab permissions", "repo", repo.Repo)
			failures[repo.Repo] = fmt.Errorf("encoding GitLab permissions: %w", err)
			continue
		}

		permissionsPath := path.Join(outputDir, "permissions", repo.Name+".json")

		// Compare with existing content to avoid unnecessary DestinationSyncer
		// reconciles when membership hasn't changed.
		existing, readErr := store.Retrieve(ctx, permissionsPath)
		if readErr == nil && bytes.Equal(existing, permissionsData) {
			logger.Info("GitLab project permissions unchanged, skipping store",
				"repo", repo.Repo, "memberCount", len(permissions))
			continue
		}

		if err := store.Store(ctx, permissionsPath, permissionsData); err != nil {
			logger.Error(err, "failed to store GitLab permissions", "repo", repo.Repo, "path", permissionsPath)
			failures[repo.Repo] = fmt.Errorf("storing GitLab permissions: %w", err)
			continue
		}

		storedPermissions = append(storedPermissions, unstructured.RawFileMetadata{
			FilePath: permissionsPath,
		})

		logger.Info("synced GitLab project permissions",
			"repo", repo.Repo, "memberCount", len(permissions))
	}
	return storedPermissions, failures
}

// recordPermissionFailures copies each repo's permission-sync failure into its
// status entry.
func recordPermissionFailures(statuses []operatorv1alpha1.GitRepoStatus, failures map[string]error) {
	for i := range statuses {
		if err, failed := failures[statuses[i].Repo]; failed {
			statuses[i].PermissionsError = err.Error()
		}
	}
}

// gcOrphanedGitPermissions removes permission files for repos that are no
// longer in the pipeline configuration.
func gcOrphanedGitPermissions(
	ctx context.Context,
	outputDir string,
	repos []operatorv1alpha1.GitRepo,
	fs *filestore.FileStore,
) {
	logger := log.FromContext(ctx)

	// The trailing slash keeps the S3 prefix listing from also matching a
	// sibling repo directory such as "permissions-api/".
	permissionsDir := path.Join(outputDir, "permissions") + "/"
	files, err := fs.ListFilesInPath(ctx, permissionsDir)
	if err != nil {
		logger.Error(err, "failed to list permission files for gc", "permissionsDir", permissionsDir)
		return
	}

	for _, filePath := range orphanedPermissionFiles(files, permissionsDir, repos) {
		logger.Info("removing permission file for repo no longer in config", "file", filePath)
		if err := fs.Delete(ctx, filePath); err != nil {
			logger.Error(err, "failed to delete orphaned permission file", "file", filePath)
		}
	}
}

// orphanedPermissionFiles returns the permission files in permissionsDir, which
// must end in "/", that belong to no configured repo. Only direct children
// count, so files outside the directory or nested inside it are never picked.
func orphanedPermissionFiles(files []string, permissionsDir string, repos []operatorv1alpha1.GitRepo) []string {
	active := make(map[string]bool, len(repos))
	for _, repo := range repos {
		active[repo.Name+".json"] = true
	}

	var orphaned []string
	for _, filePath := range files {
		name, inDir := strings.CutPrefix(filePath, permissionsDir)
		if !inDir || strings.Contains(name, "/") || active[name] {
			continue
		}
		orphaned = append(orphaned, filePath)
	}
	return orphaned
}

func (r *SourceCrawlerReconciler) handleError(ctx context.Context, sourceCrawlerCR *operatorv1alpha1.SourceCrawler, err error) error {
	logger := log.FromContext(ctx)
	logger.Error(err, "encountered error")
	reconcileErr := err
	if updateErr := controllerutils.StatusPatch(ctx, r.Client, sourceCrawlerCR, func() {
		sourceCrawlerCR.UpdateStatus("", reconcileErr)
	}); updateErr != nil {
		logger.Error(updateErr, "failed to update SourceCrawler CR status")
		return updateErr
	}
	return reconcileErr
}

// findDependents maps a changed pipeline stage back to the SourceCrawlers that depend on it.
//
// Given a SourceCrawler CR like:
//
//	apiVersion: operator.dataverse.redhat.com/v1alpha1
//	kind: SourceCrawler
//	metadata:
//	  name: my-crawler
//	  ownerReferences:
//	    - name: my-pipeline        # ← ParentPipelineNameFromOwnerReference returns "my-pipeline"
//	spec:
//	  depends:
//	    - name: chunker            # ← dependency name
//	    - name: doc-processor
//
// If a DocumentProcessor named "my-pipeline-doc-processor" changes,
// this function matches it via: "my-pipeline" + "-" + "doc-processor" == "my-pipeline-doc-processor"
// and enqueues "my-crawler" for reconciliation.
func (r *SourceCrawlerReconciler) findDependents(ctx context.Context, obj client.Object) []reconcile.Request {
	// obj is the object that has changed, so it's not SourceCrawler
	list := &operatorv1alpha1.SourceCrawlerList{}
	if err := r.List(ctx, list, client.InNamespace(obj.GetNamespace())); err != nil {
		return nil
	}
	changedName := obj.GetName()
	var requests []reconcile.Request
	for _, item := range list.Items {
		pipelineName, err := controllerutils.ParentPipelineNameFromOwnerReference(&item)
		if err != nil {
			continue
		}
		for _, dep := range item.Spec.DependsOn {
			if controllerutils.StageCRName(pipelineName, dep.Name) == changedName {
				requests = append(requests, reconcile.Request{
					NamespacedName: types.NamespacedName{Name: item.Name, Namespace: item.Namespace},
				})
				break
			}
		}
	}
	return requests
}

// findSecretDependents returns reconcile requests for SourceCrawlers that reference the changed Secret via SecretRef,
// or all git-type SourceCrawlers when the ControllerConfig secret changes (fallback token).
func (r *SourceCrawlerReconciler) findSecretDependents(ctx context.Context, obj client.Object) []reconcile.Request {
	list := &operatorv1alpha1.SourceCrawlerList{}
	if err := r.List(ctx, list, client.InNamespace(obj.GetNamespace())); err != nil {
		return nil
	}
	secretName := obj.GetName()
	isControllerConfigSecret := secretName == controllerConfigSecretRef
	var requests []reconcile.Request
	for _, item := range list.Items {
		if item.Spec.SecretRef == secretName {
			requests = append(requests, reconcile.Request{
				NamespacedName: types.NamespacedName{Name: item.Name, Namespace: item.Namespace},
			})
			continue
		}
		if isControllerConfigSecret && item.Spec.SourceCrawlerConfig.Type == operatorv1alpha1.TypeGit {
			requests = append(requests, reconcile.Request{
				NamespacedName: types.NamespacedName{Name: item.Name, Namespace: item.Namespace},
			})
		}
	}
	return requests
}

// findControllerAccountDependents maps a ControllerConfig to the failed Google
// Drive SourceCrawlers whose controller-level account it now reports usable, so
// they run again rather than wait out their error backoff.
func (r *SourceCrawlerReconciler) findControllerAccountDependents(ctx context.Context, obj client.Object) []reconcile.Request {
	config, ok := obj.(*operatorv1alpha1.ControllerConfig)
	if !ok {
		return nil
	}
	list := &operatorv1alpha1.SourceCrawlerList{}
	if err := r.List(ctx, list, client.InNamespace(config.Namespace)); err != nil {
		log.FromContext(ctx).Error(err, "failed to list SourceCrawlers for a usable Google Drive account")
		return nil
	}
	var requests []reconcile.Request
	for i := range list.Items {
		crawler := &list.Items[i]
		driveConfig := crawler.Spec.SourceCrawlerConfig.GoogleDriveConfig
		if crawler.Spec.SourceCrawlerConfig.Type != operatorv1alpha1.TypeGoogleDrive || driveConfig == nil {
			continue
		}
		credentialsSource := driveConfig.CredentialsSource()
		if credentialsSource.IsControllerAccount() &&
			meta.IsStatusConditionTrue(config.Status.Conditions, credentialsSource.ConditionType()) &&
			meta.IsStatusConditionFalse(crawler.Status.Conditions, operatorv1alpha1.SourceCrawlerCondition) {
			requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(crawler)})
		}
	}
	return requests
}

// SetupWithManager registers watches on all downstream pipeline stages, secrets and the
// ControllerConfig's Google Drive accounts so that changes to any dependency trigger a
// reconcile of the owning SourceCrawler.
func (r *SourceCrawlerReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&operatorv1alpha1.SourceCrawler{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Watches(&operatorv1alpha1.DocumentProcessor{}, handler.EnqueueRequestsFromMapFunc(r.findDependents), builder.WithPredicates(controllerutils.FilesProcessedChangedPredicate{})).
		Watches(&operatorv1alpha1.ChunksGenerator{}, handler.EnqueueRequestsFromMapFunc(r.findDependents), builder.WithPredicates(controllerutils.FilesProcessedChangedPredicate{})).
		Watches(&operatorv1alpha1.VectorEmbeddingsGenerator{}, handler.EnqueueRequestsFromMapFunc(r.findDependents), builder.WithPredicates(controllerutils.FilesProcessedChangedPredicate{})).
		Watches(&operatorv1alpha1.DestinationSyncer{}, handler.EnqueueRequestsFromMapFunc(r.findDependents), builder.WithPredicates(controllerutils.FilesProcessedChangedPredicate{})).
		Watches(&corev1.Secret{}, handler.EnqueueRequestsFromMapFunc(r.findSecretDependents)).
		Watches(&operatorv1alpha1.ControllerConfig{}, handler.EnqueueRequestsFromMapFunc(r.findControllerAccountDependents),
			builder.WithPredicates(googleDriveAccountBecameReady())).
		Named("sourcecrawler").
		WithOptions(controller.Options{
			MaxConcurrentReconciles: controllerutils.ConcurrencyOverride(controllerutils.EnvConcurrencySourceCrawler),
		}).
		Complete(r)
}
