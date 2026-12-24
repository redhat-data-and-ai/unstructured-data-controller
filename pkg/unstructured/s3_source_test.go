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
	"fmt"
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

// fakeS3Bucket serves ListObjectsV2 and GetObject for one path-style bucket.
type fakeS3Bucket struct {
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
	XMLNS       string            `xml:"xmlns,attr"`
	Name        string            `xml:"Name"`
	Prefix      string            `xml:"Prefix"`
	KeyCount    int               `xml:"KeyCount"`
	MaxKeys     int               `xml:"MaxKeys"`
	IsTruncated bool              `xml:"IsTruncated"`
	Contents    []fakeS3ListEntry `xml:"Contents"`
}

func (f *fakeS3Bucket) ServeHTTP(w http.ResponseWriter, r *http.Request) {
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

func (f *fakeS3Bucket) list(w http.ResponseWriter, prefix string) {
	result := fakeS3ListResult{
		XMLNS: "http://s3.amazonaws.com/doc/2006-03-01/", Name: testS3Bucket, Prefix: prefix, MaxKeys: 1000,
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

func (f *fakeS3Bucket) writeError(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	f.write(w, []byte("<Error><Code>"+code+"</Code><Message>"+code+"</Message></Error>"))
}

func (f *fakeS3Bucket) write(w http.ResponseWriter, body []byte) {
	if _, err := w.Write(body); err != nil {
		f.t.Errorf("writing fake S3 response: %v", err)
	}
}

func (f *fakeS3Bucket) put(key string, object fakeS3Object) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.objects[key] = object
}

func (f *fakeS3Bucket) remove(key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.objects, key)
}

func (f *fakeS3Bucket) getCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.gets
}

// newS3TestSource returns a source reading from a fake bucket holding objects.
func newS3TestSource(t *testing.T, objects map[string]fakeS3Object) (*S3BucketSource, *fakeS3Bucket, string) {
	t.Helper()
	bucket := &fakeS3Bucket{t: t, objects: objects}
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
		S3Client: client, Bucket: testS3Bucket, Prefix: testS3Prefix, OutputDir: testS3OutputDir,
		FilePool: NewFilePool(4),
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

// settleWindow is how long trackingStore keeps want calls in flight once they
// have all arrived, waiting for a call a loose limit would let through.
const settleWindow = 100 * time.Millisecond

// trackingStore records the most content Store calls in flight at once. The
// first want calls are held until all have arrived and then for settleWindow,
// so a working limit is always reached, and a call that starts while want are
// already in flight is recorded as a violation.
type trackingStore struct {
	*memStore
	want       int32
	inFlight   atomic.Int32
	peak       atomic.Int32
	violations atomic.Int32
	extra      chan struct{}
	extraOnce  sync.Once
	reached    chan struct{}
	release    sync.Once
}

func newTrackingStore(want int32) *trackingStore {
	return &trackingStore{
		memStore: newMemStore(), want: want, extra: make(chan struct{}), reached: make(chan struct{}),
	}
}

func (t *trackingStore) Store(ctx context.Context, filePath string, data []byte) error {
	// A worker writes its metadata sidecar after its content, so only content is counted.
	if strings.HasSuffix(filePath, ".json") {
		return t.memStore.Store(ctx, filePath, data)
	}
	current := t.inFlight.Add(1)
	defer t.inFlight.Add(-1)
	for {
		peak := t.peak.Load()
		if current <= peak || t.peak.CompareAndSwap(peak, current) {
			break
		}
	}
	if current > t.want {
		t.violations.Add(1)
		t.extraOnce.Do(func() { close(t.extra) })
	}
	if current == t.want {
		t.release.Do(func() {
			select {
			case <-t.extra:
			case <-time.After(settleWindow):
			}
			close(t.reached)
		})
	}
	select {
	case <-t.reached:
	case <-time.After(5 * time.Second):
		// want calls never overlapped; let the rest finish so the peak assertion reports it.
		t.release.Do(func() { close(t.reached) })
	}
	return t.memStore.Store(ctx, filePath, data)
}

// concurrencyTests are shared by the S3 and Git sources: each pool is the
// most files written at once, and no pool still syncs one at a time.
var concurrencyTests = []struct {
	name     string
	pool     func() *FilePool
	wantPeak int32
}{
	{name: "no pool syncs one file at a time", pool: func() *FilePool { return nil }, wantPeak: 1},
	{name: "limit of zero syncs one file at a time", pool: func() *FilePool { return NewFilePool(0) }, wantPeak: 1},
	{name: "limit of one syncs one file at a time", pool: func() *FilePool { return NewFilePool(1) }, wantPeak: 1},
	{name: "limit of four syncs four files at once", pool: func() *FilePool { return NewFilePool(4) }, wantPeak: 4},
}

func TestS3SyncHonoursConcurrencyLimit(t *testing.T) {
	for _, tt := range concurrencyTests {
		t.Run(tt.name, func(t *testing.T) {
			objects := map[string]fakeS3Object{}
			for _, name := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
				objects["docs/"+name+".md"] = fakeS3Object{body: name, etag: `"` + name + `"`}
			}
			source, _, _ := newS3TestSource(t, objects)
			source.FilePool = tt.pool()
			store := newTrackingStore(tt.wantPeak)

			stored, err := source.sync(context.Background(), store)

			require.NoError(t, err)
			assert.Len(t, stored, len(objects))
			assert.Equal(t, tt.wantPeak, store.peak.Load())
			assert.Zero(t, store.violations.Load(), "files started past the limit")
		})
	}
}

// Keys differing only in slashes share a filestore path, which must be written
// from the same key every time rather than whichever worker finishes last.
func TestS3SyncStoresKeysSharingAPathOnce(t *testing.T) {
	tests := []struct {
		name     string
		objects  map[string]fakeS3Object
		wantBody string
		wantUID  string
	}{
		{
			name: "the key the path maps back to wins",
			objects: map[string]fakeS3Object{
				"docs//a.md": {body: "doubled", etag: `"etag-doubled"`},
				"docs/a.md":  {body: "plain", etag: `"etag-plain"`},
			},
			wantBody: "plain",
			wantUID:  `"etag-plain"`,
		},
		{
			name: "otherwise the first listed wins",
			objects: map[string]fakeS3Object{
				"docs///a.md": {body: "tripled", etag: `"etag-tripled"`},
				"docs//a.md":  {body: "doubled", etag: `"etag-doubled"`},
			},
			wantBody: "tripled",
			wantUID:  `"etag-tripled"`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			source, _, _ := newS3TestSource(t, tt.objects)
			store := newMemStore()

			stored, err := source.sync(context.Background(), store)

			require.NoError(t, err)
			assert.Equal(t, []string{testS3OutputDir + "a.md"}, filePaths(stored))
			assert.Equal(t, tt.wantBody, string(store.files[testS3OutputDir+"a.md"]))
			assert.Equal(t, tt.wantUID, readRawMetadata(t, store, testS3OutputDir+"a.md").UID)
		})
	}
}

// heldStore holds every content Store until release is closed, announcing each
// on arrived.
type heldStore struct {
	*memStore
	arrived chan string
	release chan struct{}
}

func newHeldStore(t *testing.T) *heldStore {
	t.Helper()
	store := &heldStore{memStore: newMemStore(), arrived: make(chan string, 16), release: make(chan struct{})}
	t.Cleanup(func() { close(store.release) })
	return store
}

func (h *heldStore) Store(ctx context.Context, filePath string, data []byte) error {
	if !strings.HasSuffix(filePath, ".json") {
		h.arrived <- filePath
		<-h.release
	}
	return h.memStore.Store(ctx, filePath, data)
}

// syncUntilCancelled runs runSync, cancels it once held content writes are in
// flight, lets those writes finish and returns the sync's error.
func syncUntilCancelled(t *testing.T, store *heldStore, held int, runSync func(context.Context) error) error {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runSync(ctx) }()
	for range held {
		select {
		case <-store.arrived:
		case <-time.After(5 * time.Second):
			t.Fatal("writes never started")
		}
	}
	cancel()
	for range held {
		store.release <- struct{}{}
	}
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("the sync did not return after cancellation")
		return nil
	}
}

// A cancelled crawl starts no more downloads and deletes nothing: it has not
// seen every object, and the next reconcile resumes it.
func TestS3SyncStopsWhenCancelled(t *testing.T) {
	objects := map[string]fakeS3Object{}
	for _, name := range []string{"a", "b", "c", "d", "e", "f"} {
		objects["docs/"+name+".md"] = fakeS3Object{body: name, etag: `"` + name + `"`}
	}
	source, bucket, _ := newS3TestSource(t, objects)
	const held = 2
	source.FilePool = NewFilePool(held)
	store := newHeldStore(t)
	stalePath := testS3OutputDir + "removed.md"
	store.files[stalePath] = []byte("removed upstream")

	err := syncUntilCancelled(t, store, held, func(ctx context.Context) error {
		stored, err := source.sync(ctx, store)
		assert.Nil(t, stored)
		return err
	})

	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, "syncing "+testS3OutputDir+" stopped")
	assert.Equal(t, held, bucket.getCount(), "only the objects already started are downloaded")
	assert.Contains(t, store.files, stalePath, "a cancelled crawl must not delete")
}

// storeAll is cancelled before it starts: select may still win a free slot,
// so this pins the check made before each file.
func TestStoreAllStartsNothingOnceCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var calls atomic.Int32
	type result struct {
		stored    []RawFileMetadata
		errorList map[string]error
	}
	done := make(chan result, 1)

	go func() {
		stored, errorList := storeAll(ctx, NewFilePool(4), 0, []string{"a", "b", "c"},
			func(item string) string { return item },
			func(context.Context, string) (*RawFileMetadata, error) {
				calls.Add(1)
				return &RawFileMetadata{}, nil
			})
		done <- result{stored, errorList}
	}()

	select {
	case got := <-done:
		assert.Zero(t, calls.Load())
		assert.Empty(t, got.stored)
		assert.Empty(t, got.errorList)
	case <-time.After(5 * time.Second):
		t.Fatal("storeAll did not return")
	}
}

// A panicking file is that file's failure, not the manager's crash.
func TestStoreAllRecordsAPanicAsTheFileError(t *testing.T) {
	stored, errorList := storeAll(context.Background(), NewFilePool(2), 0, []string{"a", "b", "c"},
		func(item string) string { return item },
		func(_ context.Context, item string) (*RawFileMetadata, error) {
			if item == "b" {
				panic("nil map write")
			}
			return &RawFileMetadata{FilePath: item}, nil
		})

	assert.Equal(t, []string{"a", "c"}, filePaths(stored))
	require.Len(t, errorList, 1)
	assert.EqualError(t, errorList["b"], "panic while storing file: nil map write")
}

// A file that stalls fails on its own timeout and gives its slot to the rest.
func TestStoreAllTimesOutAStalledFile(t *testing.T) {
	pool := NewFilePool(1)
	type result struct {
		stored    []RawFileMetadata
		errorList map[string]error
	}
	done := make(chan result, 1)

	go func() {
		stored, errorList := storeAll(context.Background(), pool, 50*time.Millisecond, []string{"a", "stalled", "c"},
			func(item string) string { return item },
			func(ctx context.Context, item string) (*RawFileMetadata, error) {
				if item == "stalled" {
					<-ctx.Done()
					return nil, fmt.Errorf("transfer of %s: %w", item, ctx.Err())
				}
				return &RawFileMetadata{FilePath: item}, nil
			})
		done <- result{stored, errorList}
	}()

	var got result
	select {
	case got = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("a stalled file held up the sync")
	}
	assert.Equal(t, []string{"a", "c"}, filePaths(got.stored))
	require.Len(t, got.errorList, 1)
	require.ErrorIs(t, got.errorList["stalled"], context.DeadlineExceeded)
	held, _ := poolState(pool)
	assert.Zero(t, held, "every slot must be given back")
}
