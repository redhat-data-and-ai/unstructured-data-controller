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

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// sample spec:
//
//	spec:
//	  secretRef: operator-secret             # k8s secret with filestore AWS creds, docling key, embedding credentials
//	  dataStorageBucket: data-storage-bucket
//	  dataStorageDirectory: /tmp/cache
//	  doclingServeURL: http://docling-serve:5001
//	  maxConcurrentDoclingTasks: 5
//	  maxConcurrentLangchainTasks: 3
//	  unstructuredDataPipelineResyncInterval: 300  # seconds
//	  sourceCrawlerFilesPerStatusUpdate: 15        # optional, defaults to 15
//	  maxConcurrentEmbeddingRequests: 1            # optional, defaults to 1
//	  vectorEmbeddingsFilesPerStatusUpdate: 100    # optional, defaults to 100
//	  ldapConfig:                            # optional, required for googleDrive source type
//	    server: "ldap://ldap.example.com:389"
//	    baseUserDN: "ou=People,dc=example,dc=com"
//	    userSearchFilter: "(objectClass=person)"
//	    emailAttribute: "mail"
//	    attributes: ["uid", "mail"]
//	    bindUserName: "foobar"
//	  googleDriveConfig:                     # optional, required for googleDrive source type
//	    maxRetries: 3
//	    concurrentFolders: 5
//	    concurrentDownloads: 10
//	    workspaceUser:                       # optional, for credentialsFrom: controllerWorkspaceUser
//	      email: drive-crawler@example.com
//	status:
//	  conditions:
//	    - type: ConfigReady
//	      status: "True"
//	      message: Config is healthy

const (
	ConfigCondition = "ConfigReady"
	// GoogleDriveServiceAccountCondition reports whether googleDriveConfig.serviceAccount is usable.
	GoogleDriveServiceAccountCondition = "GoogleDriveServiceAccountReady"
	// GoogleDriveWorkspaceUserCondition reports whether googleDriveConfig.workspaceUser is usable.
	GoogleDriveWorkspaceUserCondition = "GoogleDriveWorkspaceUserReady"
	// ControllerConfigName is the name every reconciler looks the ControllerConfig up by.
	ControllerConfigName = "controllerconfig"
)

// ControllerConfigSpec defines the desired state of ControllerConfig.
type ControllerConfigSpec struct {
	// secret
	SecretRef string `json:"secretRef,omitempty"`

	// data storage
	DataStorageBucket    string `json:"dataStorageBucket,omitempty"`
	DataStorageDirectory string `json:"dataStorageDirectory,omitempty"`
	// +optional
	DataStorageBucketEndpoint string `json:"dataStorageBucketEndpoint,omitempty"`
	// +optional
	DataStorageBucketRegion string `json:"dataStorageBucketRegion,omitempty"`

	// docling
	DoclingServeURL             string `json:"doclingServeURL,omitempty"`
	MaxConcurrentDoclingTasks   int    `json:"maxConcurrentDoclingTasks,omitempty"`
	MaxConcurrentLangchainTasks int    `json:"maxConcurrentLangchainTasks,omitempty"`
	// +optional
	DoclingHTTPTimeout *int `json:"doclingHTTPTimeout,omitempty"`

	// MaxConcurrentEmbeddingRequests caps the embedding requests in flight across
	// every VectorEmbeddingsGenerator. Defaults to 1, today's behaviour.
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxConcurrentEmbeddingRequests *int32 `json:"maxConcurrentEmbeddingRequests,omitempty"`

	// vlm
	// +optional
	VLMAPIURL string `json:"vlmAPIURL,omitempty"`
	// vlmModelID is the model identifier for the VLM endpoint (e.g. "Qwen/Qwen3.8-27B-FP8").
	// +optional
	VLMModelID string `json:"vlmModelID,omitempty"`

	// vlmPipelineAPIURL is where the model named in a DocumentProcessor's
	// doclingConfig.vlm_pipeline_custom_config is served. Not to be confused
	// with vlmAPIURL above, which is the endpoint for picture description.
	//
	// The address lives here rather than on the CR so that moving the service
	// does not reconvert anything. The matching API key has no field at all,
	// because DoclingConfig is copied verbatim into ConvertedFileMetadata and
	// shipped to the destination bucket; it is read from the controller
	// Secret instead.
	// +optional
	VLMPipelineAPIURL *string `json:"vlmPipelineAPIURL,omitempty"`

	// nomic
	// +optional
	NomicEndpoint string `json:"nomicEndpoint,omitempty"`

	// gemini
	// +optional
	GeminiEndpoint string `json:"geminiEndpoint,omitempty"`

	// google drive
	// +optional
	GoogleDriveConfig *GoogleDriveControllerConfig `json:"googleDriveConfig,omitempty"`

	// ldap
	// +optional
	LDAPConfig *LDAPConfig `json:"ldapConfig,omitempty"`

	// pipeline
	// +kubebuilder:validation:Minimum=1
	UnstructuredDataPipelineResyncInterval *int `json:"unstructuredDataPipelineResyncInterval,omitempty"`

	// SourceCrawlerFilesPerStatusUpdate is how many stored files a running crawl
	// waits for before adding them to the SourceCrawler's status.filesProcessed.
	// At least 10, so a typo cannot patch status for every file. Defaults to 15.
	// +kubebuilder:validation:Minimum=10
	// +optional
	SourceCrawlerFilesPerStatusUpdate *int32 `json:"sourceCrawlerFilesPerStatusUpdate,omitempty"`

	// VectorEmbeddingsFilesPerStatusUpdate is how many files an embedding pass
	// waits for before adding them to the VectorEmbeddingsGenerator's
	// status.filesProcessed. At least 10, for the same reason as
	// SourceCrawlerFilesPerStatusUpdate. Defaults to 100.
	// +kubebuilder:validation:Minimum=10
	// +optional
	VectorEmbeddingsFilesPerStatusUpdate *int32 `json:"vectorEmbeddingsFilesPerStatusUpdate,omitempty"`

	// deprecated
	// Deprecated: This field is no longer used and will be removed in a future release.
	// +optional
	CacheDirectory string `json:"cacheDirectory,omitempty"`
	// Deprecated: use SecretRef instead.
	// +optional
	UnstructuredSecret string `json:"unstructuredSecret,omitempty"`
	// Deprecated: fields are now top-level on ControllerConfigSpec.
	// +optional
	SnowflakeConfig *SnowflakeConfig `json:"snowflakeConfig,omitempty"`
	// Deprecated: fields are now top-level on ControllerConfigSpec.
	// +optional
	UnstructuredDataProcessingConfig *UnstructuredDataProcessingConfigSpec `json:"unstructuredDataProcessingConfig,omitempty"`
}

// Deprecated: SnowflakeConfig is no longer used.
type SnowflakeConfig struct {
	Name      string `json:"name,omitempty"`
	Account   string `json:"account,omitempty"`
	User      string `json:"user,omitempty"`
	Role      string `json:"role,omitempty"`
	Region    string `json:"region,omitempty"`
	Warehouse string `json:"warehouse,omitempty"`
}

// Deprecated: fields are now top-level on ControllerConfigSpec.
type UnstructuredDataProcessingConfigSpec struct {
	MaxConcurrentDoclingTasks   int    `json:"maxConcurrentDoclingTasks,omitempty"`
	MaxConcurrentLangchainTasks int    `json:"maxConcurrentLangchainTasks,omitempty"`
	IngestionBucket             string `json:"ingestionBucket,omitempty"`
	DoclingServeURL             string `json:"doclingServeURL,omitempty"`
	CacheDirectory              string `json:"cacheDirectory,omitempty"`
	DataStorageBucket           string `json:"dataStorageBucket,omitempty"`
}

// GDriveControllerConfig holds operator-level settings for Google Drive crawling.
type GoogleDriveControllerConfig struct {
	// MaxRetries is the maximum number of retries for Google API calls. Defaults to 3.
	// +optional
	MaxRetries int `json:"maxRetries,omitempty"`
	// ConcurrentFolders is the maximum number of folders to crawl concurrently. Defaults to 5.
	// +optional
	ConcurrentFolders int `json:"concurrentFolders,omitempty"`
	// ConcurrentDownloads is the maximum number of files to download concurrently. Defaults to 10.
	// +optional
	ConcurrentDownloads int `json:"concurrentDownloads,omitempty"`
	// ServiceAccount declares a GCP service account that pipelines crawl with when
	// they set credentialsFrom: controllerServiceAccount. Its key is read from
	// GOOGLE_DRIVE_SERVICE_ACCOUNT_JSON in the controller Secret.
	// +kubebuilder:validation:XValidation:rule="self.email.endsWith('.gserviceaccount.com')",message="serviceAccount.email must be a service account address"
	// +optional
	ServiceAccount *GoogleDriveAccount `json:"serviceAccount,omitempty"`
	// WorkspaceUser declares a Google Workspace user that pipelines crawl with when
	// they set credentialsFrom: controllerWorkspaceUser. Unlike a service account it
	// belongs to the organization, so folders in Shared Drives closed to outside
	// sharing can be shared with it. Its OAuth client and refresh token are read
	// from GOOGLE_DRIVE_WORKSPACE_USER_JSON in the controller Secret. Use an
	// account that no person signs in as: crawls leave it out of every file's readers.
	// +kubebuilder:validation:XValidation:rule="!self.email.endsWith('.gserviceaccount.com')",message="workspaceUser.email must be a user address, not a service account"
	// +optional
	WorkspaceUser *GoogleDriveAccount `json:"workspaceUser,omitempty"`
}

// GoogleDriveAccount is a Google account the controller crawls with on behalf of pipelines.
type GoogleDriveAccount struct {
	// Email is the account's address. A credential that belongs to any other
	// account is refused, which catches a key or token minted for the wrong one.
	// +kubebuilder:validation:MinLength=3
	Email string `json:"email"`
}

// DefaultSourceCrawlerFilesPerStatusUpdate is used when
// SourceCrawlerFilesPerStatusUpdate is not set.
const DefaultSourceCrawlerFilesPerStatusUpdate = 15

// SourceCrawlerFilesPerUpdate returns SourceCrawlerFilesPerStatusUpdate, or
// DefaultSourceCrawlerFilesPerStatusUpdate when it is not set.
func (s *ControllerConfigSpec) SourceCrawlerFilesPerUpdate() int64 {
	if s.SourceCrawlerFilesPerStatusUpdate == nil {
		return DefaultSourceCrawlerFilesPerStatusUpdate
	}
	return int64(*s.SourceCrawlerFilesPerStatusUpdate)
}

// DefaultMaxConcurrentEmbeddingRequests is used when
// MaxConcurrentEmbeddingRequests is not set.
const DefaultMaxConcurrentEmbeddingRequests = 1

// EmbeddingRequestLimit returns MaxConcurrentEmbeddingRequests, or
// DefaultMaxConcurrentEmbeddingRequests when it is not set.
func (s *ControllerConfigSpec) EmbeddingRequestLimit() int64 {
	if s.MaxConcurrentEmbeddingRequests == nil {
		return DefaultMaxConcurrentEmbeddingRequests
	}
	return int64(*s.MaxConcurrentEmbeddingRequests)
}

// DefaultVectorEmbeddingsFilesPerStatusUpdate is used when
// VectorEmbeddingsFilesPerStatusUpdate is not set.
const DefaultVectorEmbeddingsFilesPerStatusUpdate = 100

// VectorEmbeddingsFilesPerUpdate returns VectorEmbeddingsFilesPerStatusUpdate,
// or DefaultVectorEmbeddingsFilesPerStatusUpdate when it is not set.
func (s *ControllerConfigSpec) VectorEmbeddingsFilesPerUpdate() int64 {
	if s.VectorEmbeddingsFilesPerStatusUpdate == nil {
		return DefaultVectorEmbeddingsFilesPerStatusUpdate
	}
	return int64(*s.VectorEmbeddingsFilesPerStatusUpdate)
}

// DeclaredAccount returns the account a controller-level credentials source
// names, or nil when ControllerConfig does not declare it.
func (c *GoogleDriveControllerConfig) DeclaredAccount(source GoogleDriveCredentialsSource) *GoogleDriveAccount {
	if c == nil {
		return nil
	}
	switch source {
	case CredentialsFromControllerServiceAccount:
		return c.ServiceAccount
	case CredentialsFromControllerWorkspaceUser:
		return c.WorkspaceUser
	default:
		return nil
	}
}

// IsControllerAccount reports whether the source names an account declared in
// ControllerConfig rather than the pipeline Secret.
func (s GoogleDriveCredentialsSource) IsControllerAccount() bool {
	return s.ConditionType() != ""
}

// ControllerAccountField is the googleDriveConfig field of ControllerConfig that
// declares the source's account, or "" for pipelineSecret.
func (s GoogleDriveCredentialsSource) ControllerAccountField() string {
	switch s {
	case CredentialsFromControllerServiceAccount:
		return "serviceAccount"
	case CredentialsFromControllerWorkspaceUser:
		return "workspaceUser"
	default:
		return ""
	}
}

// ConditionType is the ControllerConfig condition reporting whether the source's
// account is usable, or "" for pipelineSecret.
func (s GoogleDriveCredentialsSource) ConditionType() string {
	switch s {
	case CredentialsFromControllerServiceAccount:
		return GoogleDriveServiceAccountCondition
	case CredentialsFromControllerWorkspaceUser:
		return GoogleDriveWorkspaceUserCondition
	default:
		return ""
	}
}

// LDAPConfig holds configuration for connecting to an LDAP server for identity resolution.
type LDAPConfig struct {
	// Server is the LDAP server URL (e.g., "ldap://ldap.example.com:389").
	Server string `json:"server"`
	// GroupDN is the base DN for group searches.
	// +optional
	GroupDN string `json:"groupDN,omitempty"`
	// UserDN is the DN template for user lookups (must contain %s for the user ID).
	// +optional
	UserDN string `json:"userDN,omitempty"`
	// BaseUserDN is the base DN for user searches.
	// +optional
	BaseUserDN string `json:"baseUserDN,omitempty"`
	// UserSearchFilter is the LDAP filter for user searches (e.g., "(objectClass=person)").
	// +optional
	UserSearchFilter string `json:"userSearchFilter,omitempty"`
	// EmailAttribute is the LDAP attribute containing user email addresses (e.g., "mail").
	// +optional
	EmailAttribute string `json:"emailAttribute,omitempty"`
	// Attributes is the list of LDAP attributes to retrieve.
	// +optional
	Attributes []string `json:"attributes,omitempty"`
	// BindUserName is the username for the LDAP server. Password is fetched from the secret specified in the SecretRef field.
	// +optional
	BindUserName string `json:"bindUserName,omitempty"`
}

// ControllerConfigStatus defines the observed state of ControllerConfig.
type ControllerConfigStatus struct {
	Conditions            []metav1.Condition `json:"conditions,omitempty"`
	LastAppliedGeneration int64              `json:"lastAppliedGeneration,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Status",type=string,JSONPath=`.status.conditions[?(@.type=="ConfigReady")].status`
// +kubebuilder:printcolumn:name="Message",type=string,JSONPath=`.status.conditions[?(@.type=="ConfigReady")].message`

// ControllerConfig is the Schema for the controllerconfigs API.
type ControllerConfig struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   ControllerConfigSpec   `json:"spec,omitempty"`
	Status ControllerConfigStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// ControllerConfigList contains a list of ControllerConfig.
type ControllerConfigList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ControllerConfig `json:"items"`
}

func init() {
	SchemeBuilder.Register(&ControllerConfig{}, &ControllerConfigList{})
}

func (c *ControllerConfig) UpdateStatus(err error) {
	condition := metav1.Condition{
		Type:               ConfigCondition,
		LastTransitionTime: metav1.Now(),
	}
	if err == nil {
		condition.Status = metav1.ConditionTrue
		condition.Message = "Config is healthy"
		condition.Reason = "SuccessfullyReconciled"
		c.Status.LastAppliedGeneration = c.Generation
	} else {
		condition.Status = metav1.ConditionFalse
		condition.Message = err.Error()
		condition.Reason = "ReconcileFailed"
	}

	for i, currentCondition := range c.Status.Conditions {
		if currentCondition.Type == condition.Type {
			c.Status.Conditions[i] = condition
			return
		}
	}
	c.Status.Conditions = append(c.Status.Conditions, condition)
}

func (c *ControllerConfig) SetWaiting() {
	condition := metav1.Condition{
		Type:               ConfigCondition,
		LastTransitionTime: metav1.Now(),
		Status:             metav1.ConditionUnknown,
		Message:            "Config is getting reconciled",
		Reason:             "Waiting",
	}
	for i, currentCondition := range c.Status.Conditions {
		if currentCondition.Type == condition.Type {
			c.Status.Conditions[i] = condition
			return
		}
	}
	c.Status.Conditions = append(c.Status.Conditions, condition)
}

func (c *ControllerConfig) IsHealthy() bool {
	for _, condition := range c.Status.Conditions {
		if condition.Type == ConfigCondition && condition.Status == metav1.ConditionTrue {
			return true
		}
	}
	return false
}
