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
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/iotest"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redhat-data-and-ai/unstructured-data-controller/test/utils"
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

// newTestStore returns a FileStore in a temporary directory, backed by a fake S3.
func newTestStore(t *testing.T) (*FileStore, *utils.FakeS3) {
	t.Helper()
	fakeS3, client := utils.NewFakeS3(t)
	return &FileStore{root: t.TempDir(), s3Client: client, s3Bucket: "filestore"}, fakeS3
}

// assertStored fails unless path holds content both in the local cache, with
// no temporary file beside it, and in the bucket.
func assertStored(t *testing.T, store *FileStore, fakeS3 *utils.FakeS3, path, content string) {
	t.Helper()
	localPath := filepath.Join(store.root, path)
	local, err := os.ReadFile(localPath)
	require.NoError(t, err)
	assert.Equal(t, content, string(local))
	onlyEntry(t, filepath.Dir(localPath), filepath.Base(localPath))
	uploaded, ok := fakeS3.Object(store.s3Bucket, path)
	require.True(t, ok, "nothing uploaded to %s", path)
	assert.Equal(t, content, string(uploaded))
}

// assertNothingStored fails if the local cache holds path or a temporary file
// beside it, or if path was uploaded.
func assertNothingStored(t *testing.T, store *FileStore, fakeS3 *utils.FakeS3, path string) {
	t.Helper()
	entries, err := os.ReadDir(filepath.Dir(filepath.Join(store.root, path)))
	require.NoError(t, err)
	assert.Empty(t, entries)
	_, ok := fakeS3.Object(store.s3Bucket, path)
	assert.False(t, ok, "%s was uploaded", path)
}

// tempFileProbe hands out chunk, then before EOF checks that a temporary file
// beside path already holds it, which fails if content is buffered before writing.
type tempFileProbe struct {
	t     *testing.T
	path  string
	chunk string
	sent  bool
}

func (p *tempFileProbe) Read(buf []byte) (int, error) {
	if !p.sent {
		p.sent = true
		return copy(buf, p.chunk), nil
	}
	matches, err := filepath.Glob(p.path + ".tmp-*")
	require.NoError(p.t, err)
	require.Len(p.t, matches, 1, "no temporary file while content is still being read")
	written, err := os.ReadFile(matches[0])
	require.NoError(p.t, err)
	assert.Equal(p.t, p.chunk, string(written))
	return 0, io.EOF
}

func TestStoreFrom(t *testing.T) {
	t.Run("stores the content locally and in the bucket under the same key", func(t *testing.T) {
		store, fakeS3 := newTestStore(t)

		require.NoError(t, store.StoreFrom(t.Context(), "raw/report.pdf", strings.NewReader("report body")))

		assertStored(t, store, fakeS3, "raw/report.pdf", "report body")
	})

	t.Run("writes content to disk as it is read", func(t *testing.T) {
		store, fakeS3 := newTestStore(t)
		probe := &tempFileProbe{t: t, path: filepath.Join(store.root, "raw/report.pdf"), chunk: "report body"}

		require.NoError(t, store.StoreFrom(t.Context(), "raw/report.pdf", probe))

		assertStored(t, store, fakeS3, "raw/report.pdf", "report body")
	})

	t.Run("Store stores bytes the same way", func(t *testing.T) {
		store, fakeS3 := newTestStore(t)

		require.NoError(t, store.Store(t.Context(), "raw/report.pdf.json", []byte(`{"uid":"1"}`)))

		assertStored(t, store, fakeS3, "raw/report.pdf.json", `{"uid":"1"}`)
	})

	t.Run("a failed upload removes the local copy", func(t *testing.T) {
		store, fakeS3 := newTestStore(t)
		fakeS3.DenyPuts()

		err := store.StoreFrom(t.Context(), "raw/report.pdf", strings.NewReader("report body"))

		var responseErr *awshttp.ResponseError
		require.ErrorAs(t, err, &responseErr)
		assert.Equal(t, http.StatusForbidden, responseErr.HTTPStatusCode())
		assertNothingStored(t, store, fakeS3, "raw/report.pdf")
	})

	t.Run("a read that fails part way stores nothing", func(t *testing.T) {
		store, fakeS3 := newTestStore(t)
		errReset := errors.New("connection reset")
		content := io.MultiReader(strings.NewReader("first half"), iotest.ErrReader(errReset))

		err := store.StoreFrom(t.Context(), "raw/report.pdf", content)

		require.ErrorIs(t, err, errReset)
		assertNothingStored(t, store, fakeS3, "raw/report.pdf")
	})
}
