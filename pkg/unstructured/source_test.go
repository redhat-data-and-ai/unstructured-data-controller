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

package unstructured

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/awsclienthandler"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/filestore"
)

// newS3Fixture returns an S3BucketSource and a FileStore that one fake S3
// endpoint serves, and a file stored locally at an older ETag, so storing it
// downloads it again without asking S3 whether it exists.
func newS3Fixture(
	t *testing.T, budget *DownloadBudget, handler http.HandlerFunc,
) (*S3BucketSource, *filestore.FileStore, *RawFileMetadata) {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client := s3.New(s3.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(server.URL),
		UsePathStyle: true,
		Credentials:  aws.AnonymousCredentials{},
	})
	previousClient := awsclienthandler.FileStoreS3Client
	awsclienthandler.FileStoreS3Client = client
	t.Cleanup(func() { awsclienthandler.FileStoreS3Client = previousClient })

	root := t.TempDir()
	fs, err := filestore.New(t.Context(), root, "store")
	require.NoError(t, err)

	file := &RawFileMetadata{FilePath: "docs/a.pdf", UID: "new-etag", FileName: "a.pdf", SourceType: "s3"}
	stale := *file
	stale.UID = "old-etag"
	staleMetadata, err := json.Marshal(stale)
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Join(root, "docs"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(root, file.FilePath), []byte("old"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(root, MetadataPath(file.FilePath)), staleMetadata, 0o600))

	return &S3BucketSource{S3Client: client, Bucket: "source", DownloadBudget: budget}, fs, file
}

func TestS3SyncReservesTheListedSizeUntilTheFileIsStored(t *testing.T) {
	budget := newBudget(100)
	var downloads atomic.Int32
	source, fs, _ := newS3Fixture(t, budget, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /source":
			_, err := w.Write([]byte(`<ListBucketResult><Contents><Key>docs/a.pdf</Key>` +
				`<ETag>new-etag</ETag><Size>10</Size></Contents></ListBucketResult>`))
			assert.NoError(t, err)
		case "GET /source/docs/a.pdf":
			downloads.Add(1)
			assert.Equal(t, int64(10), reserved(budget), "reserved while downloading")
			_, err := w.Write([]byte("0123456789"))
			assert.NoError(t, err)
		case "PUT /store/docs/a.pdf":
			assert.Equal(t, int64(10), reserved(budget), "reserved while storing")
		case "PUT /store/docs/a.pdf.json":
			// The sidecar, written once the content is stored.
		case "GET /store":
			_, err := w.Write([]byte(`<ListBucketResult></ListBucketResult>`))
			assert.NoError(t, err)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
		}
	})

	stored, err := source.SyncFilesToFilestore(t.Context(), fs)

	require.NoError(t, err)
	require.Len(t, stored, 1)
	assert.Equal(t, "docs/a.pdf", stored[0].FilePath)
	assert.Equal(t, int32(1), downloads.Load())
	assert.Zero(t, reserved(budget), "released once stored")
}

func TestS3StoreFileGivesUpWhenTheContextEndsWhileItWaits(t *testing.T) {
	budget := newBudget(10)
	release, err := budget.Reserve(t.Context(), 10)
	require.NoError(t, err)
	defer release()
	var requests atomic.Int32
	source, fs, file := newS3Fixture(t, budget, func(http.ResponseWriter, *http.Request) { requests.Add(1) })
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()

	_, err = source.storeFile(ctx, fs, file, 10)

	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.ErrorContains(t, err, "waiting for the download budget")
	assert.Zero(t, requests.Load(), "nothing may be fetched before the reservation")
}
