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
	"encoding/xml"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testS3Bucket    = "source-bucket"
	testS3Prefix    = "docs/"
	testS3OutputDir = "pipelines/p/stages/crawl/"
)

type fakeS3Object struct {
	body string
	etag string
	// size overrides the listed size, so a test can list an oversized object
	// without serving one.
	size int64
}

// fakeS3 serves ListObjectsV2 and GetObject for one path-style bucket.
type fakeS3 struct {
	t       *testing.T
	mu      sync.Mutex
	objects map[string]fakeS3Object
	gets    int
	// deniedKey is refused with AccessDenied, which the SDK does not retry.
	deniedKey string
}

type fakeS3ListEntry struct {
	Key  string `xml:"Key"`
	ETag string `xml:"ETag"`
	Size int64  `xml:"Size"`
}

type fakeS3ListResult struct {
	XMLName     xml.Name          `xml:"ListBucketResult"`
	Xmlns       string            `xml:"xmlns,attr"`
	Name        string            `xml:"Name"`
	Prefix      string            `xml:"Prefix"`
	KeyCount    int               `xml:"KeyCount"`
	MaxKeys     int               `xml:"MaxKeys"`
	IsTruncated bool              `xml:"IsTruncated"`
	Contents    []fakeS3ListEntry `xml:"Contents"`
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key, ok := strings.CutPrefix(r.URL.Path, "/"+testS3Bucket)
	if !ok {
		f.writeError(w, http.StatusNotFound, "NoSuchBucket")
		return
	}
	if r.URL.Query().Get("list-type") == "2" {
		f.list(w, r.URL.Query().Get("prefix"))
		return
	}
	key = strings.TrimPrefix(key, "/")
	f.gets++
	if key == f.deniedKey {
		f.writeError(w, http.StatusForbidden, "AccessDenied")
		return
	}
	object, ok := f.objects[key]
	if !ok {
		f.writeError(w, http.StatusNotFound, "NoSuchKey")
		return
	}
	w.Header().Set("ETag", object.etag)
	f.write(w, []byte(object.body))
}

func (f *fakeS3) list(w http.ResponseWriter, prefix string) {
	result := fakeS3ListResult{
		Xmlns: "http://s3.amazonaws.com/doc/2006-03-01/", Name: testS3Bucket, Prefix: prefix, MaxKeys: 1000,
	}
	for _, key := range slices.Sorted(maps.Keys(f.objects)) {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		object := f.objects[key]
		size := object.size
		if size == 0 {
			size = int64(len(object.body))
		}
		result.Contents = append(result.Contents, fakeS3ListEntry{Key: key, ETag: object.etag, Size: size})
	}
	result.KeyCount = len(result.Contents)
	body, err := xml.Marshal(result)
	if err != nil {
		f.t.Errorf("encoding list result: %v", err)
		return
	}
	w.Header().Set("Content-Type", "application/xml")
	f.write(w, body)
}

func (f *fakeS3) writeError(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	f.write(w, []byte("<Error><Code>"+code+"</Code><Message>"+code+"</Message></Error>"))
}

func (f *fakeS3) write(w http.ResponseWriter, body []byte) {
	if _, err := w.Write(body); err != nil {
		f.t.Errorf("writing fake S3 response: %v", err)
	}
}

func (f *fakeS3) put(key string, object fakeS3Object) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.objects[key] = object
}

func (f *fakeS3) remove(key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.objects, key)
}

func (f *fakeS3) getCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.gets
}

// newS3TestSource returns a source reading from a fake bucket holding objects.
func newS3TestSource(t *testing.T, objects map[string]fakeS3Object) (*S3BucketSource, *fakeS3, string) {
	t.Helper()
	bucket := &fakeS3{t: t, objects: objects}
	server := httptest.NewServer(bucket)
	t.Cleanup(server.Close)
	client := s3.New(s3.Options{
		Region:           "us-east-1",
		BaseEndpoint:     aws.String(server.URL),
		UsePathStyle:     true,
		Credentials:      aws.AnonymousCredentials{},
		RetryMaxAttempts: 1,
	})
	source := &S3BucketSource{
		S3Client: client, Bucket: testS3Bucket, Prefix: testS3Prefix, OutputDir: testS3OutputDir, ConcurrentFiles: 4,
	}
	return source, bucket, server.URL
}

func twoS3Objects() map[string]fakeS3Object {
	return map[string]fakeS3Object{
		"docs/a.md":     {body: "alpha", etag: `"etag-a"`},
		"docs/sub/b.md": {body: "beta", etag: `"etag-b"`},
	}
}

func readRawMetadata(t *testing.T, store *memStore, filePath string) RawFileMetadata {
	t.Helper()
	data, ok := store.files[MetadataPath(filePath)]
	require.True(t, ok, "no metadata stored for %s", filePath)
	var metadata RawFileMetadata
	require.NoError(t, json.Unmarshal(data, &metadata))
	return metadata
}

func filePaths(files []RawFileMetadata) []string {
	paths := make([]string, 0, len(files))
	for _, file := range files {
		paths = append(paths, file.FilePath)
	}
	slices.Sort(paths)
	return paths
}

func TestS3SyncStoresNewObjectsWithMetadata(t *testing.T) {
	objects := twoS3Objects()
	objects["docs/folder/"] = fakeS3Object{etag: `"marker"`}
	objects["docs/huge.pdf"] = fakeS3Object{etag: `"etag-huge"`, size: maxFileSize + 1}
	source, _, serverURL := newS3TestSource(t, objects)
	store := newMemStore()

	stored, err := source.sync(context.Background(), store)

	require.NoError(t, err)
	assert.Equal(t, []string{testS3OutputDir + "a.md", testS3OutputDir + "sub/b.md"}, filePaths(stored))
	assert.Equal(t, "alpha", string(store.files[testS3OutputDir+"a.md"]))
	assert.Equal(t, "beta", string(store.files[testS3OutputDir+"sub/b.md"]))
	assert.Equal(t, RawFileMetadata{
		FilePath:   testS3OutputDir + "a.md",
		UID:        `"etag-a"`,
		FileName:   "a.md",
		FileURL:    serverURL + "/" + testS3Bucket + "/docs/a.md",
		SourceType: "s3",
	}, readRawMetadata(t, store, testS3OutputDir+"a.md"))
	assert.NotContains(t, store.files, testS3OutputDir+"folder/", "folder markers must not be stored")
	assert.NotContains(t, store.files, testS3OutputDir+"huge.pdf", "oversized objects must not be stored")
}

func TestS3SyncSkipsUnchangedObjects(t *testing.T) {
	source, bucket, _ := newS3TestSource(t, twoS3Objects())
	store := newMemStore()
	_, err := source.sync(context.Background(), store)
	require.NoError(t, err)
	getsAfterFirst, storesAfterFirst := bucket.getCount(), store.storeCount()

	stored, err := source.sync(context.Background(), store)

	require.NoError(t, err)
	assert.Empty(t, stored)
	assert.Equal(t, getsAfterFirst, bucket.getCount(), "unchanged objects must not be downloaded again")
	assert.Equal(t, storesAfterFirst, store.storeCount())
}

func TestS3SyncRewritesOnlyMetadataWhenETagIsUnchanged(t *testing.T) {
	source, bucket, _ := newS3TestSource(t, map[string]fakeS3Object{"docs/a.md": {body: "alpha", etag: `"etag-a"`}})
	store := newMemStore()
	filePath := testS3OutputDir + "a.md"
	// Metadata written before the file URL was recorded.
	older, err := json.Marshal(RawFileMetadata{FilePath: filePath, UID: `"etag-a"`})
	require.NoError(t, err)
	store.files[filePath] = []byte("alpha")
	store.files[MetadataPath(filePath)] = older

	stored, err := source.sync(context.Background(), store)

	require.NoError(t, err)
	assert.Equal(t, []string{filePath}, filePaths(stored))
	assert.Zero(t, bucket.getCount(), "content with an unchanged ETag must not be downloaded")
	assert.Equal(t, 1, store.storeCount(), "only the metadata must be rewritten")
	assert.Equal(t, "s3", readRawMetadata(t, store, filePath).SourceType)
}

func TestS3SyncDownloadsObjectWhoseETagChanged(t *testing.T) {
	source, bucket, _ := newS3TestSource(t, twoS3Objects())
	store := newMemStore()
	_, err := source.sync(context.Background(), store)
	require.NoError(t, err)
	bucket.put("docs/a.md", fakeS3Object{body: "alpha v2", etag: `"etag-a2"`})

	stored, err := source.sync(context.Background(), store)

	require.NoError(t, err)
	assert.Equal(t, []string{testS3OutputDir + "a.md"}, filePaths(stored))
	assert.Equal(t, "alpha v2", string(store.files[testS3OutputDir+"a.md"]))
	assert.Equal(t, `"etag-a2"`, readRawMetadata(t, store, testS3OutputDir+"a.md").UID)
}

func TestS3SyncDeletesFilesRemovedFromSource(t *testing.T) {
	source, bucket, _ := newS3TestSource(t, twoS3Objects())
	store := newMemStore()
	_, err := source.sync(context.Background(), store)
	require.NoError(t, err)
	bucket.remove("docs/sub/b.md")

	_, err = source.sync(context.Background(), store)

	require.NoError(t, err)
	assert.NotContains(t, store.files, testS3OutputDir+"sub/b.md")
	assert.NotContains(t, store.files, MetadataPath(testS3OutputDir+"sub/b.md"))
	assert.Contains(t, store.files, testS3OutputDir+"a.md")
	assert.Contains(t, store.files, MetadataPath(testS3OutputDir+"a.md"))
}

func TestS3SyncReportsFailedObjectAndStoresTheRest(t *testing.T) {
	source, bucket, _ := newS3TestSource(t, twoS3Objects())
	bucket.deniedKey = "docs/sub/b.md"
	store := newMemStore()

	stored, err := source.sync(context.Background(), store)

	require.ErrorContains(t, err, "file: "+testS3OutputDir+"sub/b.md, error:")
	require.ErrorContains(t, err, "AccessDenied")
	assert.Nil(t, stored)
	assert.Equal(t, "alpha", string(store.files[testS3OutputDir+"a.md"]), "a failure must not stop the other objects")
	assert.NotContains(t, store.files, testS3OutputDir+"sub/b.md")
}

func TestS3SyncFailsWhenFilestoreCannotBeListed(t *testing.T) {
	source, bucket, _ := newS3TestSource(t, twoS3Objects())
	errList := errors.New("filestore unreachable")
	store := newMemStore()
	store.listErr = errList

	stored, err := source.sync(context.Background(), store)

	require.ErrorIs(t, err, errList)
	require.ErrorContains(t, err, "listing filestore path "+testS3OutputDir)
	assert.Nil(t, stored)
	assert.Zero(t, bucket.getCount(), "nothing must be downloaded without knowing what is stored")
}

// trackingStore records the most Store calls in flight at once. Each call is
// held until want calls are in flight, so a working limit is always reached
// regardless of scheduling.
type trackingStore struct {
	*memStore
	want     int32
	inFlight atomic.Int32
	peak     atomic.Int32
	reached  chan struct{}
	release  sync.Once
}

func newTrackingStore(want int32) *trackingStore {
	return &trackingStore{memStore: newMemStore(), want: want, reached: make(chan struct{})}
}

func (t *trackingStore) Store(ctx context.Context, filePath string, data []byte) error {
	current := t.inFlight.Add(1)
	defer t.inFlight.Add(-1)
	for {
		peak := t.peak.Load()
		if current <= peak || t.peak.CompareAndSwap(peak, current) {
			break
		}
	}
	if current >= t.want {
		t.release.Do(func() { close(t.reached) })
	}
	select {
	case <-t.reached:
	case <-time.After(5 * time.Second):
		// want calls never overlapped; let the rest finish so the peak assertion reports it.
		t.release.Do(func() { close(t.reached) })
	}
	return t.memStore.Store(ctx, filePath, data)
}

// concurrencyTests are shared by the S3 and Git sources: each limit is the
// most files written at once, and a limit below one still syncs.
var concurrencyTests = []struct {
	name     string
	limit    int
	wantPeak int32
}{
	{name: "unset limit syncs one file at a time", limit: 0, wantPeak: 1},
	{name: "limit of one syncs one file at a time", limit: 1, wantPeak: 1},
	{name: "limit of four syncs four files at once", limit: 4, wantPeak: 4},
}

func TestS3SyncHonoursConcurrencyLimit(t *testing.T) {
	for _, tt := range concurrencyTests {
		t.Run(tt.name, func(t *testing.T) {
			objects := map[string]fakeS3Object{}
			for _, name := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
				objects["docs/"+name+".md"] = fakeS3Object{body: name, etag: `"` + name + `"`}
			}
			source, _, _ := newS3TestSource(t, objects)
			source.ConcurrentFiles = tt.limit
			store := newTrackingStore(tt.wantPeak)

			stored, err := source.sync(context.Background(), store)

			require.NoError(t, err)
			assert.Len(t, stored, len(objects))
			assert.Equal(t, tt.wantPeak, store.peak.Load())
		})
	}
}
