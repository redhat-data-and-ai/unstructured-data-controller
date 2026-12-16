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

package k8sclient

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1alpha1 "github.com/redhat-data-and-ai/unstructured-data-controller/api/v1alpha1"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/filestatus"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive/google"
)

func pipelineWithStages(stages ...operatorv1alpha1.PipelineStage) *operatorv1alpha1.UnstructuredDataPipeline {
	return &operatorv1alpha1.UnstructuredDataPipeline{
		Spec: operatorv1alpha1.UnstructuredDataPipelineSpec{Stages: stages},
	}
}

func syncerStage(name, bucket, prefix string, stageType operatorv1alpha1.UnstructuredDataType,
) operatorv1alpha1.PipelineStage {
	return operatorv1alpha1.PipelineStage{
		Name: name,
		Type: operatorv1alpha1.StageTypeDestinationSyncer,
		DestinationSyncerConfig: &operatorv1alpha1.DestinationSyncerConfig{
			Type:                stageType,
			S3DestinationConfig: operatorv1alpha1.S3Config{Bucket: bucket, Prefix: prefix},
		},
	}
}

// The bucket a citation image is read from comes off this stage, so picking
// the wrong one reads another product's data.
func TestS3Destination(t *testing.T) {
	pipeline := pipelineWithStages(
		operatorv1alpha1.PipelineStage{Name: "convert", Type: operatorv1alpha1.StageTypeDocumentProcessor},
		syncerStage("sync", "output-bucket", "processed/", operatorv1alpha1.TypeS3),
	)

	destination := s3Destination(pipeline)

	require.NotNil(t, destination)
	assert.Equal(t, "output-bucket", destination.Bucket)
	assert.Equal(t, "processed/", destination.Prefix)
}

func TestS3Destination_NoneToPick(t *testing.T) {
	tests := []struct {
		name     string
		pipeline *operatorv1alpha1.UnstructuredDataPipeline
	}{
		{name: "no stages at all", pipeline: pipelineWithStages()},
		{
			name: "no syncer stage",
			pipeline: pipelineWithStages(operatorv1alpha1.PipelineStage{
				Name: "convert", Type: operatorv1alpha1.StageTypeDocumentProcessor,
			}),
		},
		{
			name: "a syncer with no config",
			pipeline: pipelineWithStages(operatorv1alpha1.PipelineStage{
				Name: "sync", Type: operatorv1alpha1.StageTypeDestinationSyncer,
			}),
		},
		{
			name:     "a syncer that is not s3",
			pipeline: pipelineWithStages(syncerStage("sync", "output-bucket", "", "gcs")),
		},
		{
			name:     "a syncer with no bucket",
			pipeline: pipelineWithStages(syncerStage("sync", "", "processed/", operatorv1alpha1.TypeS3)),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Nil(t, s3Destination(test.pipeline))
		})
	}
}

// A syncer with no bucket is skipped rather than ending the search, so a
// usable one later in the list is still found.
func TestS3Destination_SkipsAnUnusableSyncer(t *testing.T) {
	pipeline := pipelineWithStages(
		syncerStage("sync-nowhere", "", "", operatorv1alpha1.TypeS3),
		syncerStage("sync", "output-bucket", "processed/", operatorv1alpha1.TypeS3),
	)

	destination := s3Destination(pipeline)

	require.NotNil(t, destination)
	assert.Equal(t, "output-bucket", destination.Bucket)
}

// driveStage builds a crawler stage of the given source type.
func driveStage(
	sourceType operatorv1alpha1.UnstructuredDataType, folderURL string,
) operatorv1alpha1.PipelineStage {
	stage := operatorv1alpha1.PipelineStage{
		Name: "crawl",
		Type: operatorv1alpha1.StageTypeSourceCrawler,
		SourceCrawlerConfig: &operatorv1alpha1.SourceCrawlerConfig{
			Type: sourceType,
		},
	}
	if folderURL != "" {
		stage.SourceCrawlerConfig.GoogleDriveConfig = &operatorv1alpha1.GoogleDriveConfig{
			Folders: []operatorv1alpha1.GoogleDriveFolders{{URL: folderURL}},
		}
	}
	return stage
}

func TestDriveSearchStage(t *testing.T) {
	const folder = "https://drive.google.com/drive/folders/abc123"

	tests := []struct {
		name          string
		pipeline      *operatorv1alpha1.UnstructuredDataPipeline
		wantNil       bool
		wantStageName string
	}{
		{
			// No marker needed: crawling Drive is what makes it searchable.
			name: "a Drive crawler",
			pipeline: pipelineWithStages(
				driveStage(operatorv1alpha1.TypeGoogleDrive, folder),
			),
			wantStageName: "crawl",
		},
		{
			// The corpus and the credential both come from the Drive crawler,
			// so another source offers neither.
			name: "an S3 crawler",
			pipeline: pipelineWithStages(
				driveStage(operatorv1alpha1.TypeS3, ""),
			),
			wantNil: true,
		},
		{
			name: "a Drive crawler with no googleDriveConfig",
			pipeline: pipelineWithStages(
				driveStage(operatorv1alpha1.TypeGoogleDrive, ""),
			),
			wantNil: true,
		},
		{
			name:     "a pipeline with no stages",
			pipeline: pipelineWithStages(),
			wantNil:  true,
		},
		{
			// The stage name locates the files in the destination bucket, so
			// the right one has to come back, not just a non-nil config.
			name: "the Drive stage is found among others",
			pipeline: pipelineWithStages(
				operatorv1alpha1.PipelineStage{Name: "convert", Type: operatorv1alpha1.StageTypeDocumentProcessor},
				driveStage(operatorv1alpha1.TypeGoogleDrive, folder),
			),
			wantStageName: "crawl",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, stage := driveSearchStage(tt.pipeline)

			if tt.wantNil {
				assert.Nil(t, got)
				assert.Empty(t, stage.Name)
				return
			}
			require.NotNil(t, got)
			require.Len(t, got.Folders, 1)
			assert.Equal(t, folder, got.Folders[0].URL)
			// The whole stage comes back so the caller reads its query config
			// from the same place the folders came from.
			assert.Equal(t, tt.wantStageName, stage.Name)
		})
	}
}

// objectReader serves one pipeline, one Secret and optionally a ControllerConfig
// through Get, the only call GetPipelineDriveSearchConfig makes.
type objectReader struct {
	client.Client
	pipeline *operatorv1alpha1.UnstructuredDataPipeline
	secret   *corev1.Secret
	config   *operatorv1alpha1.ControllerConfig
}

func (r objectReader) Get(_ context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	switch target := obj.(type) {
	case *operatorv1alpha1.UnstructuredDataPipeline:
		if key.Name != r.pipeline.Name || key.Namespace != r.pipeline.Namespace {
			return apierrors.NewNotFound(schema.GroupResource{Resource: "unstructureddatapipelines"}, key.Name)
		}
		r.pipeline.DeepCopyInto(target)
	case *corev1.Secret:
		if key.Name != r.secret.Name || key.Namespace != r.secret.Namespace {
			return apierrors.NewNotFound(schema.GroupResource{Resource: "secrets"}, key.Name)
		}
		r.secret.DeepCopyInto(target)
	case *operatorv1alpha1.ControllerConfig:
		if r.config == nil || key != client.ObjectKeyFromObject(r.config) {
			return apierrors.NewNotFound(schema.GroupResource{Resource: "controllerconfigs"}, key.Name)
		}
		r.config.DeepCopyInto(target)
	default:
		return fmt.Errorf("unexpected object type %T", obj)
	}
	return nil
}

// The search must run as the account the crawler uses, chosen by the same rule.
func TestGetPipelineDriveSearchConfigUsesTheSecretsOneCredential(t *testing.T) {
	const namespace = "pipelines"
	t.Setenv("UNSTRUCTURED_DATA_CONTROLLER_NAMESPACE", namespace)

	crawl := driveStage(operatorv1alpha1.TypeGoogleDrive, "https://drive.google.com/drive/folders/abc123")
	crawl.QueryConfig = &operatorv1alpha1.QueryConfig{
		Type:      operatorv1alpha1.QueryEndpointTypeSnowflake,
		Snowflake: &operatorv1alpha1.SnowflakeQueryConfig{Database: "db", Schema: "marts", Table: "files"},
	}
	pipeline := pipelineWithStages(crawl)
	pipeline.Name = "drive-pipeline"
	pipeline.Namespace = namespace
	pipeline.Spec.SecretRef = "pipeline-secret"

	userCredential := []byte(`{"type":"authorized_user","client_id":"id","client_secret":"secret",` +
		`"refresh_token":"token"}`)
	serviceAccountKey := []byte(`{"type":"service_account","client_email":"sa@project.iam.gserviceaccount.com",` +
		`"private_key":"key"}`)

	tests := []struct {
		name     string
		data     map[string][]byte
		wantType option.CredentialsType
		wantErr  error
	}{
		{
			name:     "a service account key",
			data:     map[string][]byte{google.PipelineServiceAccountKey: serviceAccountKey},
			wantType: option.ServiceAccount,
		},
		{
			name:     "a user credential",
			data:     map[string][]byte{google.PipelineWorkspaceUserKey: userCredential},
			wantType: option.AuthorizedUser,
		},
		{
			name: "both credentials are refused",
			data: map[string][]byte{
				google.PipelineServiceAccountKey: serviceAccountKey,
				google.PipelineWorkspaceUserKey:  userCredential,
			},
			wantErr: google.ErrConflictingCredentials,
		},
		{name: "no credential is refused", data: map[string][]byte{}, wantErr: google.ErrNoCredential},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			secret := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: pipeline.Spec.SecretRef, Namespace: namespace},
				Data:       tt.data,
			}
			k8sClient := &Client{client: objectReader{pipeline: pipeline, secret: secret}}

			searchConfig, err := k8sClient.GetPipelineDriveSearchConfig(context.Background(), pipeline.Name)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantType, searchConfig.Credential.Type())
			assert.Equal(t, []string{"abc123"}, searchConfig.FolderIDs)
		})
	}
}

// A pipeline crawling with a controller-level account is searched with that
// same account, and only once the controller has verified it.
func TestGetPipelineDriveSearchConfigUsesAControllerLevelAccount(t *testing.T) {
	const namespace = "pipelines"
	t.Setenv("UNSTRUCTURED_DATA_CONTROLLER_NAMESPACE", namespace)

	workspaceUser := operatorv1alpha1.CredentialsFromControllerWorkspaceUser
	crawl := driveStage(operatorv1alpha1.TypeGoogleDrive, "https://drive.google.com/drive/folders/abc123")
	crawl.SourceCrawlerConfig.GoogleDriveConfig.CredentialsFrom = &workspaceUser
	crawl.QueryConfig = &operatorv1alpha1.QueryConfig{
		Type:      operatorv1alpha1.QueryEndpointTypeSnowflake,
		Snowflake: &operatorv1alpha1.SnowflakeQueryConfig{Database: "db", Schema: "marts", Table: "files"},
	}
	pipeline := pipelineWithStages(crawl)
	pipeline.Name = "drive-pipeline"
	pipeline.Namespace = namespace

	userCredential := []byte(`{"type":"authorized_user","client_id":"id","client_secret":"secret",` +
		`"refresh_token":"token"}`)
	controllerConfig := func(declared bool, verified metav1.ConditionStatus) *operatorv1alpha1.ControllerConfig {
		config := &operatorv1alpha1.ControllerConfig{
			ObjectMeta: metav1.ObjectMeta{
				Name: operatorv1alpha1.ControllerConfigName, Namespace: namespace, Generation: 2,
			},
			Spec: operatorv1alpha1.ControllerConfigSpec{
				SecretRef:         "operator-secret",
				GoogleDriveConfig: &operatorv1alpha1.GoogleDriveControllerConfig{},
			},
		}
		if declared {
			config.Spec.GoogleDriveConfig.WorkspaceUser = &operatorv1alpha1.GoogleDriveAccount{Email: "crawler@example.com"}
		}
		config.Status.Conditions = []metav1.Condition{{
			Type: operatorv1alpha1.GoogleDriveWorkspaceUserCondition, Status: verified, Reason: "Checked",
			ObservedGeneration: config.Generation,
		}}
		return config
	}
	// The account was verified before the ControllerConfig last changed, for
	// example before workspaceUser.email named another address.
	verifiedForEarlierSpec := controllerConfig(true, metav1.ConditionTrue)
	verifiedForEarlierSpec.Status.Conditions[0].ObservedGeneration = verifiedForEarlierSpec.Generation - 1

	tests := []struct {
		name       string
		config     *operatorv1alpha1.ControllerConfig
		secretData map[string][]byte
		wantErr    string
		wantErrIs  error
	}{
		{
			name:       "a verified account is used",
			config:     controllerConfig(true, metav1.ConditionTrue),
			secretData: map[string][]byte{google.ControllerWorkspaceUser.SecretKey: userCredential},
		},
		{
			name:       "an undeclared account is refused",
			config:     controllerConfig(false, metav1.ConditionTrue),
			secretData: map[string][]byte{google.ControllerWorkspaceUser.SecretKey: userCredential},
			wantErr:    "ControllerConfig declares no workspaceUser",
		},
		{
			name:       "an account that failed its check is refused",
			config:     controllerConfig(true, metav1.ConditionFalse),
			secretData: map[string][]byte{google.ControllerWorkspaceUser.SecretKey: userCredential},
			wantErr:    "is not verified",
		},
		{
			name:       "an account verified for an earlier generation is refused",
			config:     verifiedForEarlierSpec,
			secretData: map[string][]byte{google.ControllerWorkspaceUser.SecretKey: userCredential},
			wantErr:    "has not been verified since it last changed",
		},
		{
			name:       "a missing key is refused",
			config:     controllerConfig(true, metav1.ConditionTrue),
			secretData: map[string][]byte{},
			wantErrIs:  google.ErrNoCredential,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			secret := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: "operator-secret", Namespace: namespace},
				Data:       tt.secretData,
			}
			k8sClient := &Client{client: objectReader{pipeline: pipeline, secret: secret, config: tt.config}}

			searchConfig, err := k8sClient.GetPipelineDriveSearchConfig(context.Background(), pipeline.Name)
			switch {
			case tt.wantErr != "":
				require.ErrorContains(t, err, tt.wantErr)
			case tt.wantErrIs != nil:
				require.ErrorIs(t, err, tt.wantErrIs)
			default:
				require.NoError(t, err)
				assert.Equal(t, option.AuthorizedUser, searchConfig.Credential.Type())
			}
		})
	}
}

// snowflakeStage builds a stage that records its files in the named table.
func snowflakeStage(name string, stageType operatorv1alpha1.StageType, table string) operatorv1alpha1.PipelineStage {
	return operatorv1alpha1.PipelineStage{
		Name: name,
		Type: stageType,
		QueryConfig: &operatorv1alpha1.QueryConfig{
			Type: operatorv1alpha1.QueryEndpointTypeSnowflake,
			Snowflake: &operatorv1alpha1.SnowflakeQueryConfig{
				Database: "docs-db",
				Schema:   "public",
				Table:    table,
			},
		},
	}
}

// Like a pipeline whose crawler has no query config: every stage that has one
// is kept in pipeline order with its own type, database and schema. Accounts
// match case-insensitively, and a stage with no account joins any.
func TestFileStatusQueryConfig(t *testing.T) {
	convertedStage := snowflakeStage("converted", operatorv1alpha1.StageTypeDocumentProcessor, "CONVERTED_MV")
	convertedStage.QueryConfig.Snowflake.Account = "GDADCLC-TEST"
	chunksStage := snowflakeStage("chunks", operatorv1alpha1.StageTypeChunksGenerator, "CHUNKS_MV")
	chunksStage.QueryConfig.Snowflake.Account = "gdadclc-test"
	chunksStage.QueryConfig.Snowflake.Database = "chunks-db"
	chunksStage.QueryConfig.Snowflake.Schema = "staging"
	pipeline := pipelineWithStages(
		operatorv1alpha1.PipelineStage{Name: "crawl", Type: operatorv1alpha1.StageTypeSourceCrawler},
		convertedStage,
		chunksStage,
		snowflakeStage("embeddings", operatorv1alpha1.StageTypeVectorEmbeddingsGenerator, "EMBEDDINGS_MV"),
		operatorv1alpha1.PipelineStage{Name: "sync", Type: operatorv1alpha1.StageTypeDestinationSyncer},
	)

	queryConfig, err := fileStatusQueryConfig(pipeline)

	require.NoError(t, err)
	assert.Equal(t, &filestatus.QueryConfig{
		Stages: []filestatus.StageMV{
			{
				Name: "converted", Type: "DocumentProcessor", ProviderType: filestatus.StatusQuerierTypeSnowflake,
				Database: "docs-db", Schema: "public", Table: "CONVERTED_MV",
			},
			{
				Name: "chunks", Type: "ChunksGenerator", ProviderType: filestatus.StatusQuerierTypeSnowflake,
				Database: "chunks-db", Schema: "staging", Table: "CHUNKS_MV",
			},
			{
				Name: "embeddings", Type: "VectorEmbeddingsGenerator", ProviderType: filestatus.StatusQuerierTypeSnowflake,
				Database: "docs-db", Schema: "public", Table: "EMBEDDINGS_MV",
			},
		},
	}, queryConfig)
}

func TestFileStatusQueryConfig_StagesFileStatusCannotQuery(t *testing.T) {
	// The enum allows only snowflake through the API server, so another type is set directly.
	otherTypeStage := snowflakeStage("embeddings", operatorv1alpha1.StageTypeVectorEmbeddingsGenerator, "EMBEDDINGS")
	otherTypeStage.QueryConfig.Type = "postgres"
	accountAStage := snowflakeStage("converted", operatorv1alpha1.StageTypeDocumentProcessor, "CONVERTED_MV")
	accountAStage.QueryConfig.Snowflake.Account = "ACCOUNT-A"
	accountBStage := snowflakeStage("chunks", operatorv1alpha1.StageTypeChunksGenerator, "CHUNKS_MV")
	accountBStage.QueryConfig.Snowflake.Account = "ACCOUNT-B"

	tests := []struct {
		name     string
		pipeline *operatorv1alpha1.UnstructuredDataPipeline
		wantErr  string
	}{
		{name: "no stages at all", pipeline: pipelineWithStages(),
			wantErr: `pipeline "docs" has no stage with a query config`},
		{
			name: "no stage has a query config",
			pipeline: pipelineWithStages(
				operatorv1alpha1.PipelineStage{Name: "crawl", Type: operatorv1alpha1.StageTypeSourceCrawler},
				operatorv1alpha1.PipelineStage{Name: "sync", Type: operatorv1alpha1.StageTypeDestinationSyncer},
			),
			wantErr: `pipeline "docs" has no stage with a query config`,
		},
		{
			name: "a snowflake query config with no snowflake block",
			pipeline: pipelineWithStages(operatorv1alpha1.PipelineStage{
				Name:        "crawl",
				Type:        operatorv1alpha1.StageTypeSourceCrawler,
				QueryConfig: &operatorv1alpha1.QueryConfig{Type: operatorv1alpha1.QueryEndpointTypeSnowflake},
			}),
			wantErr: `pipeline "docs" stage "crawl" has no snowflake query config`,
		},
		{
			name: "a query config type file status does not support",
			pipeline: pipelineWithStages(
				snowflakeStage("converted", operatorv1alpha1.StageTypeDocumentProcessor, "CONVERTED_MV"),
				otherTypeStage,
			),
			wantErr: `pipeline "docs" stage "embeddings" has query config type "postgres", which file status does not support`,
		},
		{
			name:     "stages in different Snowflake accounts",
			pipeline: pipelineWithStages(accountAStage, accountBStage),
			wantErr: `pipeline "docs" has stages in Snowflake accounts "ACCOUNT-A" and "ACCOUNT-B", ` +
				"which file status cannot join",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.pipeline.Name = "docs"

			queryConfig, err := fileStatusQueryConfig(tt.pipeline)

			require.EqualError(t, err, tt.wantErr)
			assert.Nil(t, queryConfig)
		})
	}
}

// The crawler's table lists every file, so it leads even when the spec lists it
// after another stage that records its files.
func TestFileStatusQueryConfig_CrawlerLeads(t *testing.T) {
	pipeline := pipelineWithStages(
		snowflakeStage("convert", operatorv1alpha1.StageTypeDocumentProcessor, "CONVERTED_MV"),
		snowflakeStage("crawl", operatorv1alpha1.StageTypeSourceCrawler, "CRAWLED_MV"),
		snowflakeStage("chunks", operatorv1alpha1.StageTypeChunksGenerator, "CHUNKS_MV"),
	)

	queryConfig, err := fileStatusQueryConfig(pipeline)

	require.NoError(t, err)
	stageNames := make([]string, 0, len(queryConfig.Stages))
	for _, stage := range queryConfig.Stages {
		stageNames = append(stageNames, stage.Name)
	}
	assert.Equal(t, []string{"crawl", "convert", "chunks"}, stageNames)
}

// A second crawler's files would be joined to the first crawler's and never listed.
func TestFileStatusQueryConfig_MoreThanOneCrawler(t *testing.T) {
	pipeline := pipelineWithStages(
		snowflakeStage("crawl-s3", operatorv1alpha1.StageTypeSourceCrawler, "S3_MV"),
		snowflakeStage("crawl-git", operatorv1alpha1.StageTypeSourceCrawler, "GIT_MV"),
	)
	pipeline.Name = "two"

	queryConfig, err := fileStatusQueryConfig(pipeline)

	require.EqualError(t, err, `pipeline "two" has more than one SourceCrawler stage with a query config, `+
		"which file status does not support")
	assert.Nil(t, queryConfig)
}

// A missing pipeline is reported with the sentinel, so callers can answer 404
// rather than treat it as a broken one.
func TestGetFileStatusQueryConfig(t *testing.T) {
	const namespace = "pipelines"
	t.Setenv("UNSTRUCTURED_DATA_CONTROLLER_NAMESPACE", namespace)
	pipeline := pipelineWithStages(snowflakeStage("crawl", operatorv1alpha1.StageTypeSourceCrawler, "CRAWLED_FILES"))
	pipeline.Name = "docs"
	pipeline.Namespace = namespace
	k8sClient := &Client{client: objectReader{pipeline: pipeline}}

	cfg, err := k8sClient.GetFileStatusQueryConfig(context.Background(), "docs")
	require.NoError(t, err)
	assert.Equal(t, "CRAWLED_FILES", cfg.Stages[0].Table)

	cfg, err = k8sClient.GetFileStatusQueryConfig(context.Background(), "missing")
	require.ErrorIs(t, err, ErrPipelineNotFound)
	assert.Nil(t, cfg)
}
