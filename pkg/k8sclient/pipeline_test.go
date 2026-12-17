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

// Every stage with a query config is listed in spec order, whatever its type,
// how many of them there are, or which account it names. A stage file status
// cannot query is still listed, so its status is reported as unknown rather
// than left out.
func TestFileStatusQueryConfig_ListsEveryStageWithAQueryConfig(t *testing.T) {
	otherType := snowflakeStage("embeddings", operatorv1alpha1.StageTypeVectorEmbeddingsGenerator, "EMBEDDINGS")
	otherType.QueryConfig.Type = "postgres" // the enum only applies through the API server
	otherType.QueryConfig.Snowflake = nil
	noBlock := snowflakeStage("chunks", operatorv1alpha1.StageTypeChunksGenerator, "CHUNKS")
	noBlock.QueryConfig.Snowflake = nil
	otherAccount := snowflakeStage("crawl-git", operatorv1alpha1.StageTypeSourceCrawler, "GIT_MV")
	otherAccount.QueryConfig.Snowflake.Account = "ACCOUNT-B"
	pipeline := pipelineWithStages(
		snowflakeStage("convert", operatorv1alpha1.StageTypeDocumentProcessor, "CONVERTED_MV"),
		snowflakeStage("crawl-s3", operatorv1alpha1.StageTypeSourceCrawler, "S3_MV"),
		otherAccount,
		noBlock,
		otherType,
	)

	queryConfig, err := fileStatusQueryConfig(pipeline)

	require.NoError(t, err)
	assert.Equal(t, []filestatus.StageMV{
		{Name: "convert", Type: "DocumentProcessor", ProviderType: filestatus.StatusQuerierTypeSnowflake,
			Database: "docs-db", Schema: "public", Table: "CONVERTED_MV"},
		{Name: "crawl-s3", Type: "SourceCrawler", ProviderType: filestatus.StatusQuerierTypeSnowflake,
			Database: "docs-db", Schema: "public", Table: "S3_MV"},
		{Name: "crawl-git", Type: "SourceCrawler", ProviderType: filestatus.StatusQuerierTypeSnowflake,
			Database: "docs-db", Schema: "public", Table: "GIT_MV"},
		{Name: "chunks", Type: "ChunksGenerator", ProviderType: filestatus.StatusQuerierTypeSnowflake},
		{Name: "embeddings", Type: "VectorEmbeddingsGenerator", ProviderType: "postgres"},
	}, queryConfig.Stages)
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

const testPipelineName = "docs"

// A caller falls back to another stage's table only when the pipeline lacks
// the asked-for config, so that case needs its own sentinel and a missing
// pipeline must not match it.
func TestGetPipelineQueryConfig(t *testing.T) {
	const namespace = "pipelines"
	t.Setenv("UNSTRUCTURED_DATA_CONTROLLER_NAMESPACE", namespace)
	pipeline := pipelineWithStages(
		snowflakeStage("embeddings", operatorv1alpha1.StageTypeVectorEmbeddingsGenerator, "EMBEDDINGS_MV"))
	pipeline.Name = testPipelineName
	pipeline.Namespace = namespace
	k8sClient := &Client{client: objectReader{pipeline: pipeline}}

	tests := []struct {
		name         string
		pipelineName string
		stageType    operatorv1alpha1.StageType
		want         *QueryConfig
		wantErr      error
		wantNotErr   error
	}{
		{
			name:         "a configured stage resolves to its table",
			pipelineName: testPipelineName,
			stageType:    operatorv1alpha1.StageTypeVectorEmbeddingsGenerator,
			want:         &QueryConfig{Database: "docs-db", Schema: "public", Table: "EMBEDDINGS_MV"},
		},
		{
			name:         "a stage without a query config is ErrNoQueryConfig",
			pipelineName: testPipelineName,
			stageType:    operatorv1alpha1.StageTypeChunksGenerator,
			wantErr:      ErrNoQueryConfig,
		},
		{
			name:         "a missing pipeline is not ErrNoQueryConfig",
			pipelineName: "absent",
			stageType:    operatorv1alpha1.StageTypeChunksGenerator,
			wantNotErr:   ErrNoQueryConfig,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			queryConfig, err := k8sClient.GetPipelineQueryConfig(context.Background(), tt.pipelineName, tt.stageType)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				return
			}
			if tt.wantNotErr != nil {
				require.Error(t, err)
				assert.NotErrorIs(t, err, tt.wantNotErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, queryConfig)
		})
	}
}

// Both search tables must come from one chunking: the chunks table is the one
// the embeddings stage is built from, not merely the first chunks stage.
func TestGetPipelineSearchQueryConfigs(t *testing.T) {
	const namespace = "pipelines"
	t.Setenv("UNSTRUCTURED_DATA_CONTROLLER_NAMESPACE", namespace)

	markdownChunks := snowflakeStage("chunk-md", operatorv1alpha1.StageTypeChunksGenerator, "MD_CHUNKS_MV")
	doclingChunks := snowflakeStage("chunk-docling", operatorv1alpha1.StageTypeChunksGenerator, "DOCLING_CHUNKS_MV")
	embeddings := snowflakeStage("embed", operatorv1alpha1.StageTypeVectorEmbeddingsGenerator, "EMBEDDINGS_MV")
	embeddings.DependsOn = []operatorv1alpha1.StageDependency{{Name: "chunk-docling"}}
	noConfigChunks := operatorv1alpha1.PipelineStage{Name: "chunk", Type: operatorv1alpha1.StageTypeChunksGenerator}
	embeddingsOnBare := snowflakeStage("embed", operatorv1alpha1.StageTypeVectorEmbeddingsGenerator, "EMBEDDINGS_MV")
	embeddingsOnBare.DependsOn = []operatorv1alpha1.StageDependency{{Name: "chunk"}}

	embeddingsTable := QueryConfig{Database: "docs-db", Schema: "public", Table: "EMBEDDINGS_MV"}

	tests := []struct {
		name         string
		stages       []operatorv1alpha1.PipelineStage
		pipelineName string
		want         *SearchQueryConfigs
		wantErr      error
	}{
		{
			name:         "the chunks table is the stage the embeddings depend on",
			stages:       []operatorv1alpha1.PipelineStage{markdownChunks, doclingChunks, embeddings},
			pipelineName: testPipelineName,
			want: &SearchQueryConfigs{
				Embeddings: embeddingsTable,
				Chunks:     &QueryConfig{Database: "docs-db", Schema: "public", Table: "DOCLING_CHUNKS_MV"},
			},
		},
		{
			name:         "a dependency without a query config leaves no chunks table",
			stages:       []operatorv1alpha1.PipelineStage{markdownChunks, noConfigChunks, embeddingsOnBare},
			pipelineName: testPipelineName,
			want:         &SearchQueryConfigs{Embeddings: embeddingsTable},
		},
		{
			name:         "no embeddings query config is ErrNoQueryConfig",
			stages:       []operatorv1alpha1.PipelineStage{markdownChunks},
			pipelineName: testPipelineName,
			wantErr:      ErrNoQueryConfig,
		},
		{
			name:         "a missing pipeline is ErrPipelineNotFound",
			stages:       []operatorv1alpha1.PipelineStage{embeddings},
			pipelineName: "absent",
			wantErr:      ErrPipelineNotFound,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pipeline := pipelineWithStages(tt.stages...)
			pipeline.Name = testPipelineName
			pipeline.Namespace = namespace
			k8sClient := &Client{client: objectReader{pipeline: pipeline}}

			got, err := k8sClient.GetPipelineSearchQueryConfigs(context.Background(), tt.pipelineName)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Nil(t, got)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
