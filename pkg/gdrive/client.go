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

package gdrive

import (
	"context"
	"io"
	"strings"

	"golang.org/x/sync/singleflight"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/cache"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive/google"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive/ldap"
)

// Client wraps Controller-GoogleClient, Google Drive, LDAP, and cache clients to provide
// folder crawling and permission resolution functionality.
type Client struct {
	globalGoogleClient google.GoogleClient
	googleClient       google.GoogleClient
	ldapClient         ldap.Client
	cacheClient        cache.Cache
	groupFlight        singleflight.Group
	// accountEmail is the address googleClient acts as, and accountLocalPart
	// its part before the "@", which is how expanded group members arrive.
	accountEmail     string
	accountLocalPart string
}

// NewClient creates a new gdrive Client with the provided dependencies.
// accountEmail is the address googleClient acts as, which GetFilePermissions
// leaves out of every ACL; empty turns that filter off.
func NewClient(
	googleClient google.GoogleClient,
	globalGoogleClient google.GoogleClient,
	ldapClient ldap.Client,
	cacheClient cache.Cache,
	accountEmail string,
) (*Client, error) {
	localPart, _, _ := strings.Cut(accountEmail, "@")
	return &Client{
		globalGoogleClient: globalGoogleClient,
		googleClient:       googleClient,
		ldapClient:         ldapClient,
		cacheClient:        cacheClient,
		accountEmail:       accountEmail,
		accountLocalPart:   localPart,
	}, nil
}

// Close releases resources held by the underlying clients.
func (c *Client) Close() {
	c.googleClient.Close()
}

// DownloadFile downloads the content of a Google Drive file.
// For Google Workspace files (Docs, Sheets, Slides), it exports
// to a portable format. The caller must close the returned
// ReadCloser.
func (c *Client) DownloadFile(
	ctx context.Context,
	fileID string,
	maxRetries int,
) (io.ReadCloser, error) {
	return c.googleClient.DownloadFile(ctx, fileID, maxRetries)
}
