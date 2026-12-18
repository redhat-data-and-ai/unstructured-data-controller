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
	"io"
	"net/http"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/awsclienthandler"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/filestore"
	"github.com/redhat-data-and-ai/unstructured-data-controller/test/utils"
)

// trackedBody records whether a response body was closed.
type trackedBody struct {
	io.ReadCloser
	closed bool
}

func (b *trackedBody) Close() error {
	b.closed = true
	return b.ReadCloser.Close()
}

// bodyTracker is an http.RoundTripper that tracks every response body it returns.
type bodyTracker struct {
	bodies []*trackedBody
}

func (bt *bodyTracker) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := http.DefaultTransport.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	body := &trackedBody{ReadCloser: resp.Body}
	bt.bodies = append(bt.bodies, body)
	resp.Body = body
	return resp, nil
}

func (bt *bodyTracker) assertAllClosed(t *testing.T) {
	t.Helper()
	require.NotEmpty(t, bt.bodies)
	for _, body := range bt.bodies {
		assert.True(t, body.closed, "response body left open")
	}
}

func TestS3BucketSourceStoreFile(t *testing.T) {
	fakeS3, client := utils.NewFakeS3(t)
	// filestore.New takes its S3 client from here.
	previousClient := awsclienthandler.FileStoreS3Client
	awsclienthandler.FileStoreS3Client = client
	t.Cleanup(func() { awsclienthandler.FileStoreS3Client = previousClient })
	store, err := filestore.New(t.Context(), t.TempDir(), "filestore")
	require.NoError(t, err)
	tracker := &bodyTracker{}
	sourceClient := s3.New(client.Options(), func(options *s3.Options) {
		options.HTTPClient = &http.Client{Transport: tracker}
	})
	source := &S3BucketSource{S3Client: sourceClient, Bucket: "source", Prefix: "incoming/", OutputDir: "raw"}

	t.Run("stores a changed object in the filestore", func(t *testing.T) {
		fakeS3.SetObject("source", "incoming/report.pdf", []byte("report body"))

		stored, err := source.storeFile(t.Context(), store, &RawFileMetadata{FilePath: "raw/report.pdf", UID: "etag-1"})

		require.NoError(t, err)
		assert.True(t, stored)
		content, ok := fakeS3.Object("filestore", "raw/report.pdf")
		require.True(t, ok, "object not stored in the filestore")
		assert.Equal(t, "report body", string(content))
		tracker.assertAllClosed(t)
	})

	t.Run("reports an object it cannot get and records no metadata", func(t *testing.T) {
		stored, err := source.storeFile(t.Context(), store, &RawFileMetadata{FilePath: "raw/missing.pdf", UID: "etag-2"})

		var noSuchKey *s3types.NoSuchKey
		require.ErrorAs(t, err, &noSuchKey)
		assert.False(t, stored)
		_, ok := fakeS3.Object("filestore", MetadataPath("raw/missing.pdf"))
		assert.False(t, ok, "metadata recorded for an object that was not stored")
	})
}
