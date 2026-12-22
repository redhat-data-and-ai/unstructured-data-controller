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

package google

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	cloudidentity "google.golang.org/api/cloudidentity/v1"
	drive "google.golang.org/api/drive/v3"
	"google.golang.org/api/option"
	htransport "google.golang.org/api/transport/http"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/httpclient"
)

// GoogleClient defines the interface for Google API operations
// used by the gdrive package.
type GoogleClient interface {
	GetFilePermissions(
		ctx context.Context, fileID string, maxRetries int,
	) ([]*drive.Permission, error)
	GetGroupMembers(
		ctx context.Context, groupEmail string,
	) ([]string, error)
	ListFolderContents(
		ctx context.Context, folderID string, maxRetries int,
	) ([]*drive.File, error)
	GetFileMetadata(
		ctx context.Context, fileID string, maxRetries int,
	) (*drive.File, error)
	DownloadFile(
		ctx context.Context, fileID string, maxRetries int,
	) (io.ReadCloser, error)
	Close()
}

// Client implements GoogleClient using Google Drive and Cloud
// Identity APIs.
type Client struct {
	driveService         *drive.Service
	cloudIdentityService *cloudidentity.Service
	// httpClient is an authenticated HTTP client used for direct
	// export URL requests (bypasses the 10 MB Files.Export limit).
	httpClient           exportClient
	importFormatsMu      sync.Mutex
	importFormatsCache   map[string][]string
	importFormatsFetched bool
}

// exportClient is the part of *http.Client used for export downloads and Close.
type exportClient interface {
	httpclient.Client
	CloseIdleConnections()
}

// Close releases resources held by the client, including idle HTTP connections.
func (c *Client) Close() {
	c.httpClient.CloseIdleConnections()
}

// NewClient creates a new Google API client using service account
// credentials.
func NewClient(
	ctx context.Context,
	credentialsFile string,
) (*Client, error) {
	opts := []option.ClientOption{
		option.WithAuthCredentialsFile(option.ServiceAccount, credentialsFile),
		option.WithScopes(drive.DriveReadonlyScope),
	}

	driveService, err := drive.NewService(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf(
			"failed to create Drive service: %w", err)
	}

	cloudIdentityService, err := cloudidentity.NewService(
		ctx,
		option.WithAuthCredentialsFile(option.ServiceAccount, credentialsFile),
		option.WithScopes(
			cloudidentity.CloudIdentityGroupsReadonlyScope),
	)
	if err != nil {
		return nil, fmt.Errorf(
			"failed to create Cloud Identity service: %w", err)
	}

	// Create an authenticated HTTP client with the same
	// credentials for direct export URL requests.
	httpClient, _, err := htransport.NewClient(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf(
			"failed to create HTTP client: %w", err)
	}

	return &Client{
		driveService:         driveService,
		cloudIdentityService: cloudIdentityService,
		httpClient:           httpClient,
	}, nil
}

// NewClientFromCredential creates a Google API client that acts as the
// credential's account, with read-only Drive access. Only a service account
// also gets the Cloud Identity service for group lookups: a user's token is
// granted Drive access alone.
func NewClientFromCredential(
	ctx context.Context,
	credential *Credential,
) (*Client, error) {
	// With no JSON the libraries fall back to ambient credentials, such as the
	// node's metadata server, instead of failing.
	if credential == nil || len(credential.raw) == 0 {
		return nil, fmt.Errorf(
			"%w: no credential to build a client from", ErrInvalidCredential)
	}
	// google.golang.org/api does not enforce the declared type on this path,
	// so ParseCredential is what guarantees the JSON matches it.
	credentialsOption := option.WithAuthCredentialsJSON(
		credential.credentialType, credential.raw)
	opts := []option.ClientOption{
		credentialsOption,
		option.WithScopes(drive.DriveReadonlyScope),
	}

	driveService, err := drive.NewService(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf(
			"failed to create Drive service: %w", err)
	}

	httpClient, _, err := htransport.NewClient(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf(
			"failed to create HTTP client: %w", err)
	}

	client := &Client{
		driveService: driveService,
		httpClient:   httpClient,
	}
	if credential.credentialType != option.ServiceAccount {
		return client, nil
	}

	cloudIdentityService, err := cloudidentity.NewService(
		ctx,
		credentialsOption,
		option.WithScopes(
			cloudidentity.CloudIdentityGroupsReadonlyScope),
	)
	if err != nil {
		return nil, fmt.Errorf(
			"failed to create Cloud Identity service: %w", err)
	}
	client.cloudIdentityService = cloudIdentityService
	return client, nil
}

// AccountEmail asks Drive which address the client acts as. It always makes the
// call, so it also proves the key or token still works: a rejected credential
// fails here, and IsTokenRejected recognises the error.
func (c *Client) AccountEmail(
	ctx context.Context,
	maxRetries int,
) (string, error) {
	var about *drive.About
	err := withRetry(ctx, maxRetries, "AccountEmail",
		func() error {
			var callErr error
			about, callErr = c.driveService.About.Get().
				Context(ctx).
				Fields("user(emailAddress)").
				Do()
			return callErr
		})
	if err != nil {
		return "", fmt.Errorf(
			"failed to read the account address from Drive: %w", err)
	}
	if about.User == nil || about.User.EmailAddress == "" {
		return "", errors.New("drive reported no address for this credential")
	}
	return about.User.EmailAddress, nil
}
