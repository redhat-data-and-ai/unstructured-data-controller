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
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gitclient"
)

// progressRecorder is a ProgressFunc target that sums what it is told.
type progressRecorder struct {
	mu    sync.Mutex
	total int
}

func (r *progressRecorder) add(count int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.total += count
}

func (r *progressRecorder) sum() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.total
}

func TestProgressFuncReport(t *testing.T) {
	t.Run("a nil func does nothing", func(t *testing.T) {
		var progress ProgressFunc
		assert.NotPanics(t, func() { progress.report(3) })
	})

	tests := []struct {
		name  string
		count int
		want  int
	}{
		{"a positive count is passed on", 3, 3},
		{"zero is not reported", 0, 0},
		{"a negative count is not reported", -1, 0},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			recorder := &progressRecorder{}
			ProgressFunc(recorder.add).report(test.count)
			assert.Equal(t, test.want, recorder.sum())
		})
	}
}

func newTestGitSource(recorder *progressRecorder) *GitSource {
	source := &GitSource{OutputDir: testOutputDir + "repo", RepoSlug: "repo", Revision: "main"}
	if recorder != nil {
		source.Progress = recorder.add
	}
	return source
}

func gitEntries() []gitclient.FileEntry {
	return []gitclient.FileEntry{
		{Path: "docs/a.md", Hash: "hash-a", Content: []byte("a")},
		{Path: "docs/b.md", Hash: "hash-b", Content: []byte("b")},
	}
}

func TestGitStoreEntriesReportsEachStoredFile(t *testing.T) {
	recorder := &progressRecorder{}
	store := newMemStore()

	stored, err := newTestGitSource(recorder).storeEntries(t.Context(), store, gitEntries())

	require.NoError(t, err)
	assert.Len(t, stored, 2)
	assert.Equal(t, 2, recorder.sum())
}

func TestGitStoreEntriesDoesNotReportUnchangedFiles(t *testing.T) {
	store := newMemStore()
	_, err := newTestGitSource(nil).storeEntries(t.Context(), store, gitEntries())
	require.NoError(t, err)

	recorder := &progressRecorder{}
	stored, err := newTestGitSource(recorder).storeEntries(t.Context(), store, gitEntries())

	require.NoError(t, err)
	assert.Empty(t, stored)
	assert.Equal(t, 0, recorder.sum())
}

func TestGitStoreEntriesReportsOnlyFilesThatWereStored(t *testing.T) {
	recorder := &progressRecorder{}
	store := newMemStore()
	store.storeErr = errors.New("bucket unavailable")
	store.failPrefix = testOutputDir + "repo/docs/b.md"

	stored, err := newTestGitSource(recorder).storeEntries(t.Context(), store, gitEntries())

	require.ErrorContains(t, err, "bucket unavailable")
	assert.Len(t, stored, 1)
	assert.Equal(t, 1, recorder.sum())
}

// fakeS3 serves ListObjectsV2 and GetObject for one bucket from a map.
// Keys in missing are listed but answer GetObject with NoSuchKey.
type fakeS3 struct {
	t       *testing.T
	bucket  string
	objects map[string]string
	missing map[string]bool
}

func (f *fakeS3) write(w http.ResponseWriter, body string) {
	if _, err := io.WriteString(w, body); err != nil {
		f.t.Errorf("fake S3 writing a response: %v", err)
	}
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, "/"+f.bucket), "/")
	if key == "" {
		var contents strings.Builder
		for objectKey, body := range f.objects {
			_, _ = fmt.Fprintf(&contents, `<Contents><Key>%s</Key><ETag>"etag-%s"</ETag><Size>%d</Size></Contents>`,
				objectKey, body, len(body))
		}
		w.Header().Set("Content-Type", "application/xml")
		f.write(w, fmt.Sprintf(`<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`+
			`<Name>%s</Name><KeyCount>%d</KeyCount><IsTruncated>false</IsTruncated>%s</ListBucketResult>`,
			f.bucket, len(f.objects), contents.String()))
		return
	}
	body, ok := f.objects[key]
	if !ok || f.missing[key] {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusNotFound)
		f.write(w, `<Error><Code>NoSuchKey</Code><Message>not found</Message></Error>`)
		return
	}
	f.write(w, body)
}

func newTestS3Source(t *testing.T, fake *fakeS3, recorder *progressRecorder) *S3BucketSource {
	t.Helper()
	fake.t = t
	server := httptest.NewServer(fake)
	t.Cleanup(server.Close)
	source := &S3BucketSource{
		S3Client: s3.New(s3.Options{
			Region:       "us-east-1",
			BaseEndpoint: aws.String(server.URL),
			UsePathStyle: true,
			Credentials:  aws.AnonymousCredentials{},
		}),
		Bucket:    fake.bucket,
		Prefix:    "docs/",
		OutputDir: testOutputDir,
	}
	if recorder != nil {
		source.Progress = recorder.add
	}
	return source
}

func TestS3SyncReportsEachStoredFile(t *testing.T) {
	fake := &fakeS3{bucket: "source", objects: map[string]string{"docs/a.pdf": "a", "docs/b.pdf": "b"}}
	recorder := &progressRecorder{}

	stored, err := newTestS3Source(t, fake, recorder).sync(t.Context(), newMemStore())

	require.NoError(t, err)
	assert.Len(t, stored, 2)
	assert.Equal(t, 2, recorder.sum())
}

func TestS3SyncDoesNotReportUnchangedFiles(t *testing.T) {
	fake := &fakeS3{bucket: "source", objects: map[string]string{"docs/a.pdf": "a"}}
	store := newMemStore()
	source := newTestS3Source(t, fake, nil)
	_, err := source.sync(t.Context(), store)
	require.NoError(t, err)

	recorder := &progressRecorder{}
	source.Progress = recorder.add
	stored, err := source.sync(t.Context(), store)

	require.NoError(t, err)
	assert.Empty(t, stored)
	assert.Equal(t, 0, recorder.sum())
}

// The sync returns no files when any object fails, so progress is the only
// record of the files it did store.
func TestS3SyncReportsStoredFilesEvenWhenAnotherFails(t *testing.T) {
	fake := &fakeS3{
		bucket:  "source",
		objects: map[string]string{"docs/a.pdf": "a", "docs/b.pdf": "b"},
		missing: map[string]bool{"docs/b.pdf": true},
	}
	recorder := &progressRecorder{}

	stored, err := newTestS3Source(t, fake, recorder).sync(t.Context(), newMemStore())

	require.ErrorContains(t, err, testOutputDir+"b.pdf")
	assert.Nil(t, stored)
	assert.Equal(t, 1, recorder.sum())
}

func TestGDriveSyncReportsEveryWriteItCounts(t *testing.T) {
	client := newFakeDriveClient()
	client.content["doc1"] = []byte("pdf bytes")
	client.content["doc2"] = []byte("more bytes")
	client.crawls["root"] = crawlOf(
		rootRecord("root"),
		fileRecord("doc1", "a.pdf", "application/pdf", t1),
		fileRecord("doc2", "b.pdf", "application/pdf", t1),
	)
	recorder := &progressRecorder{}
	source := newTestSource(client, newClock())
	source.Progress = recorder.add

	stored := runSync(t, source, newMemStore())

	assert.Len(t, stored, 2)
	assert.Positive(t, source.MetadataWritten)
	assert.Equal(t, len(stored)+source.MetadataWritten, recorder.sum())
}

func TestGDriveSyncReportsAbsentItemsBeingMarked(t *testing.T) {
	client := newFakeDriveClient()
	client.content["doc1"] = []byte("pdf")
	client.crawls["root"] = crawlOf(rootRecord("root"), fileRecord("doc1", "a.pdf", "application/pdf", t1))
	store := newMemStore()
	source := newTestSource(client, newClock())
	runSync(t, source, store)

	client.crawls["root"] = crawlOf(rootRecord("root"))
	recorder := &progressRecorder{}
	source.Progress = recorder.add
	runSync(t, source, store)

	record := readRecord(t, store, "doc1.pdf.json")
	require.Equal(t, 1, record.MissedCrawls, "the missing file must have its record rewritten")
	assert.Equal(t, source.MetadataWritten, recorder.sum())
}
