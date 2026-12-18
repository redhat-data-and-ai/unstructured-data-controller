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

package filestore

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// onlyEntry fails unless dir holds exactly want, so a stray temporary file shows up.
func onlyEntry(t *testing.T, dir, want string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	assert.Equal(t, []string{want}, names)
}

func TestWriteFileAtomic(t *testing.T) {
	t.Run("writes the contents with the usual permissions", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "converted.json")

		require.NoError(t, writeFileAtomic(path, []byte(`{"ok":true}`)))

		data, err := os.ReadFile(path)
		require.NoError(t, err)
		assert.Equal(t, `{"ok":true}`, string(data))
		info, err := os.Stat(path)
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0o644), info.Mode().Perm())
		onlyEntry(t, dir, "converted.json")
	})

	t.Run("replaces an existing file whole", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "converted.json")
		require.NoError(t, os.WriteFile(path, []byte("an older and much longer body"), 0o644))

		require.NoError(t, writeFileAtomic(path, []byte("new")))

		data, err := os.ReadFile(path)
		require.NoError(t, err)
		assert.Equal(t, "new", string(data))
		onlyEntry(t, dir, "converted.json")
	})

	t.Run("a missing directory is an error", func(t *testing.T) {
		err := writeFileAtomic(filepath.Join(t.TempDir(), "missing", "converted.json"), []byte("x"))
		assert.ErrorIs(t, err, os.ErrNotExist)
	})

	t.Run("a failed rename leaves no temporary file behind", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "converted.json")
		// A non-empty directory where the file should go makes the rename fail.
		require.NoError(t, os.MkdirAll(filepath.Join(path, "occupied"), 0o755))

		require.Error(t, writeFileAtomic(path, []byte("x")))

		onlyEntry(t, dir, "converted.json")
	})
}

// stageListing is a ListObjectsV2 page listing the larger object first, so the
// test sees the store reorder them.
const stageListing = `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
<Name>filestore-bucket</Name><Prefix>pipelines/p/stages/convert/</Prefix><KeyCount>2</KeyCount>
<MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>
<Contents><Key>pipelines/p/stages/convert/big.json</Key><ETag>&quot;etag-big&quot;</ETag><Size>200</Size></Contents>
<Contents><Key>pipelines/p/stages/convert/small.json</Key><ETag>&quot;etag-small&quot;</ETag><Size>10</Size></Contents>
</ListBucketResult>`

// newListingStore returns a FileStore whose bucket answers every list request
// with status and body.
func newListingStore(t *testing.T, status int, body string) *FileStore {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("list-type") != "2" || r.URL.Path != "/filestore-bucket" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
		}
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(status)
		if _, err := w.Write([]byte(body)); err != nil {
			t.Errorf("writing fake S3 response: %v", err)
		}
	}))
	t.Cleanup(server.Close)
	client := s3.New(s3.Options{
		Region:           "us-east-1",
		BaseEndpoint:     aws.String(server.URL),
		UsePathStyle:     true,
		Credentials:      aws.AnonymousCredentials{},
		RetryMaxAttempts: 1,
	})
	return &FileStore{root: t.TempDir(), s3Client: client, s3Bucket: "filestore-bucket"}
}

func TestListFilesWithETags(t *testing.T) {
	t.Run("lists each file with its ETag, smallest first", func(t *testing.T) {
		store := newListingStore(t, http.StatusOK, stageListing)

		files, err := store.ListFilesWithETags(context.Background(), "pipelines/p/stages/convert/")

		require.NoError(t, err)
		assert.Equal(t, []StoredFile{
			{Path: "pipelines/p/stages/convert/small.json", ETag: `"etag-small"`},
			{Path: "pipelines/p/stages/convert/big.json", ETag: `"etag-big"`},
		}, files)
	})

	t.Run("a listing failure is returned", func(t *testing.T) {
		store := newListingStore(t, http.StatusForbidden,
			"<Error><Code>AccessDenied</Code><Message>AccessDenied</Message></Error>")

		files, err := store.ListFilesWithETags(context.Background(), "pipelines/p/stages/convert/")

		var apiErr smithy.APIError
		require.ErrorAs(t, err, &apiErr)
		assert.Equal(t, "AccessDenied", apiErr.ErrorCode())
		assert.Nil(t, files)
	})
}

// ListFilesInPath is built on ListFilesWithETags and must keep its order.
func TestListFilesInPathListsSmallestFirst(t *testing.T) {
	store := newListingStore(t, http.StatusOK, stageListing)

	files, err := store.ListFilesInPath(context.Background(), "pipelines/p/stages/convert/")

	require.NoError(t, err)
	assert.Equal(t, []string{"pipelines/p/stages/convert/small.json", "pipelines/p/stages/convert/big.json"}, files)
}
