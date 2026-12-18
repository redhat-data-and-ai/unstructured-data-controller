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
	"crypto/md5" //nolint:gosec // S3 ETags are MD5; nothing here relies on it for security.
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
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
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/filestore"
)

const (
	testDestinationBucket = "destination-bucket"
	testDestinationPrefix = "product/destination"
	testDestinationStage  = "convert"
	testStageDir          = "pipelines/p/stages/convert/"
)

// destinationObject is an object held by the fake destination bucket.
type destinationObject struct {
	body string
	etag string
	// sha256 is the stored checksum HeadObject reports; empty for none.
	sha256 string
}

// fakeDestination serves ListObjectsV2, HeadObject, PutObject and DeleteObject
// for one path-style bucket and records what it was asked.
type fakeDestination struct {
	t       *testing.T
	mu      sync.Mutex
	objects map[string]destinationObject
	heads   []string
	puts    []string
	deletes []string
	// listDenied, putDeniedKey and deleteDeniedKey are refused with
	// AccessDenied, which the SDK does not retry.
	listDenied      bool
	putDeniedKey    string
	deleteDeniedKey string
	// holdPut, when set, is called as each PUT arrives and the func it returns
	// once the PUT is answered.
	holdPut func() (done func())
}

type destinationListEntry struct {
	Key  string `xml:"Key"`
	ETag string `xml:"ETag"`
	Size int64  `xml:"Size"`
}

type destinationListResult struct {
	XMLName     xml.Name               `xml:"ListBucketResult"`
	Xmlns       string                 `xml:"xmlns,attr"`
	Name        string                 `xml:"Name"`
	Prefix      string                 `xml:"Prefix"`
	KeyCount    int                    `xml:"KeyCount"`
	MaxKeys     int                    `xml:"MaxKeys"`
	IsTruncated bool                   `xml:"IsTruncated"`
	Contents    []destinationListEntry `xml:"Contents"`
}

func (f *fakeDestination) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Read before locking, so a slow upload does not serialise the others.
	body, err := io.ReadAll(r.Body)
	if err != nil {
		f.t.Errorf("reading request body: %v", err)
		return
	}
	if r.Method == http.MethodPut && f.holdPut != nil {
		// Held outside f.mu, so a held PUT blocks no other request.
		done := f.holdPut()
		defer done()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	key, ok := strings.CutPrefix(r.URL.Path, "/"+testDestinationBucket)
	if !ok {
		f.writeError(w, http.StatusNotFound, "NoSuchBucket")
		return
	}
	key = strings.TrimPrefix(key, "/")
	switch {
	case r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2":
		f.list(w, r.URL.Query().Get("prefix"))
	case r.Method == http.MethodHead:
		f.head(w, key)
	case r.Method == http.MethodPut:
		f.put(w, key, body)
	case r.Method == http.MethodDelete && key == f.deleteDeniedKey:
		f.writeError(w, http.StatusForbidden, "AccessDenied")
	case r.Method == http.MethodDelete:
		f.deletes = append(f.deletes, key)
		delete(f.objects, key)
		w.WriteHeader(http.StatusNoContent)
	default:
		f.t.Errorf("unexpected request %s %s", r.Method, r.URL)
		f.writeError(w, http.StatusBadRequest, "InvalidRequest")
	}
}

func (f *fakeDestination) list(w http.ResponseWriter, prefix string) {
	if f.listDenied {
		f.writeError(w, http.StatusForbidden, "AccessDenied")
		return
	}
	result := destinationListResult{
		Xmlns: "http://s3.amazonaws.com/doc/2006-03-01/", Name: testDestinationBucket, Prefix: prefix, MaxKeys: 1000,
	}
	for _, key := range slices.Sorted(maps.Keys(f.objects)) {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		object := f.objects[key]
		result.Contents = append(result.Contents,
			destinationListEntry{Key: key, ETag: object.etag, Size: int64(len(object.body))})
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

func (f *fakeDestination) head(w http.ResponseWriter, key string) {
	f.heads = append(f.heads, key)
	object, ok := f.objects[key]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.Header().Set("ETag", object.etag)
	w.Header().Set("Content-Length", fmt.Sprint(len(object.body)))
	if object.sha256 != "" {
		w.Header().Set("x-amz-checksum-sha256", object.sha256)
	}
	w.WriteHeader(http.StatusOK)
}

func (f *fakeDestination) put(w http.ResponseWriter, key string, body []byte) {
	if key == f.putDeniedKey {
		f.writeError(w, http.StatusForbidden, "AccessDenied")
		return
	}
	f.puts = append(f.puts, key)
	object := destinationObject{body: string(body), etag: md5ETag(string(body)), sha256: sha256Checksum(string(body))}
	f.objects[key] = object
	w.Header().Set("ETag", object.etag)
	w.WriteHeader(http.StatusOK)
}

func (f *fakeDestination) writeError(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	f.write(w, []byte("<Error><Code>"+code+"</Code><Message>"+code+"</Message></Error>"))
}

func (f *fakeDestination) write(w http.ResponseWriter, body []byte) {
	if _, err := w.Write(body); err != nil {
		f.t.Errorf("writing fake S3 response: %v", err)
	}
}

// requests returns, sorted, the keys each kind of call was made for.
func (f *fakeDestination) requests() (heads, puts, deletes []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Sorted(slices.Values(f.heads)), slices.Sorted(slices.Values(f.puts)),
		slices.Sorted(slices.Values(f.deletes))
}

func (f *fakeDestination) bodies() map[string]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	bodies := map[string]string{}
	for key, object := range f.objects {
		bodies[key] = object.body
	}
	return bodies
}

// upstreamFiles is an in-memory FileRetriever that counts reads.
type upstreamFiles struct {
	mu        sync.Mutex
	contents  map[string]string
	retrieved []string
}

func (u *upstreamFiles) Retrieve(_ context.Context, filePath string) ([]byte, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.retrieved = append(u.retrieved, filePath)
	body, ok := u.contents[filePath]
	if !ok {
		return nil, fmt.Errorf("file does not exist: %s", filePath)
	}
	return []byte(body), nil
}

func (u *upstreamFiles) retrieveCount() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return len(u.retrieved)
}

// listing returns the stage listing the filestore would give for contents,
// with the MD5 ETags S3 computes for an unencrypted single-part upload.
func (u *upstreamFiles) listing() []filestore.StoredFile {
	files := make([]filestore.StoredFile, 0, len(u.contents))
	for _, filePath := range slices.Sorted(maps.Keys(u.contents)) {
		files = append(files, filestore.StoredFile{Path: filePath, ETag: md5ETag(u.contents[filePath])})
	}
	return files
}

func md5ETag(body string) string {
	sum := md5.Sum([]byte(body)) //nolint:gosec // see the import
	return `"` + hex.EncodeToString(sum[:]) + `"`
}

func sha256Checksum(body string) string {
	sum := sha256.Sum256([]byte(body))
	return base64.StdEncoding.EncodeToString(sum[:])
}

// syncedKey is where the syncer puts the stage file named name.
func syncedKey(name string) string {
	return testDestinationPrefix + "/stages/" + testDestinationStage + "/" + name
}

// storedCopy is a destination object written by an earlier sync of body.
func storedCopy(body string) destinationObject {
	return destinationObject{body: body, etag: md5ETag(body), sha256: sha256Checksum(body)}
}

func newTestDestination(t *testing.T, objects map[string]destinationObject) (*S3Destination, *fakeDestination) {
	t.Helper()
	bucket := &fakeDestination{t: t, objects: objects}
	server := httptest.NewServer(bucket)
	t.Cleanup(server.Close)
	client := s3.New(s3.Options{
		Region:           "us-east-1",
		BaseEndpoint:     aws.String(server.URL),
		UsePathStyle:     true,
		Credentials:      aws.AnonymousCredentials{},
		RetryMaxAttempts: 1,
	})
	destination := &S3Destination{
		S3Client: client, Bucket: testDestinationBucket, Prefix: testDestinationPrefix,
		StageName: testDestinationStage, ConcurrentFiles: 4,
	}
	return destination, bucket
}

func TestSyncFilesToDestination(t *testing.T) {
	tests := []struct {
		name     string
		upstream map[string]string
		// noUpstreamETags lists the upstream files without ETags.
		noUpstreamETags bool
		destination     map[string]destinationObject
		wantRetrieved   int
		wantHeads       []string
		wantPuts        []string
		wantDeletes     []string
		wantBodies      map[string]string
	}{
		{
			name:        "a file whose ETag matches is not read, checked or uploaded",
			upstream:    map[string]string{testStageDir + "a.json": "alpha"},
			destination: map[string]destinationObject{syncedKey("a.json"): storedCopy("alpha")},
			wantBodies:  map[string]string{syncedKey("a.json"): "alpha"},
		},
		{
			// As with SSE-KMS, where the ETag is not the content MD5.
			name:     "a file whose ETag differs but whose checksum matches is checked and not uploaded",
			upstream: map[string]string{testStageDir + "a.json": "alpha"},
			destination: map[string]destinationObject{syncedKey("a.json"): {
				body: "alpha", etag: `"opaque-kms-etag"`, sha256: sha256Checksum("alpha"),
			}},
			wantRetrieved: 1,
			wantHeads:     []string{syncedKey("a.json")},
			wantBodies:    map[string]string{syncedKey("a.json"): "alpha"},
		},
		{
			name:          "a changed file is uploaded",
			upstream:      map[string]string{testStageDir + "a.json": "alpha v2"},
			destination:   map[string]destinationObject{syncedKey("a.json"): storedCopy("alpha")},
			wantRetrieved: 1,
			wantHeads:     []string{syncedKey("a.json")},
			wantPuts:      []string{syncedKey("a.json")},
			wantBodies:    map[string]string{syncedKey("a.json"): "alpha v2"},
		},
		{
			name:          "a new file is uploaded",
			upstream:      map[string]string{testStageDir + "docs/b.json": "beta"},
			destination:   map[string]destinationObject{},
			wantRetrieved: 1,
			wantHeads:     []string{syncedKey("docs/b.json")},
			wantPuts:      []string{syncedKey("docs/b.json")},
			wantBodies:    map[string]string{syncedKey("docs/b.json"): "beta"},
		},
		{
			name:     "a file removed upstream is deleted at the destination",
			upstream: map[string]string{testStageDir + "a.json": "alpha"},
			destination: map[string]destinationObject{
				syncedKey("a.json"):    storedCopy("alpha"),
				syncedKey("gone.json"): storedCopy("gone"),
			},
			wantDeletes: []string{syncedKey("gone.json")},
			wantBodies:  map[string]string{syncedKey("a.json"): "alpha"},
		},
		{
			// An empty ETag on both sides says nothing about the content.
			name:            "a file with no ETag on either side is checked",
			upstream:        map[string]string{testStageDir + "a.json": "alpha v2"},
			noUpstreamETags: true,
			destination: map[string]destinationObject{syncedKey("a.json"): {
				body: "alpha", sha256: sha256Checksum("alpha"),
			}},
			wantRetrieved: 1,
			wantHeads:     []string{syncedKey("a.json")},
			wantPuts:      []string{syncedKey("a.json")},
			wantBodies:    map[string]string{syncedKey("a.json"): "alpha v2"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			destination, bucket := newTestDestination(t, tt.destination)
			store := &upstreamFiles{contents: tt.upstream}
			files := store.listing()
			if tt.noUpstreamETags {
				for i := range files {
					files[i].ETag = ""
				}
			}

			err := destination.SyncFilesToDestination(context.Background(), store, files)

			require.NoError(t, err)
			heads, puts, deletes := bucket.requests()
			assert.Equal(t, tt.wantRetrieved, store.retrieveCount(), "files read from the filestore")
			assert.Equal(t, tt.wantHeads, heads, "HeadObject calls")
			assert.Equal(t, tt.wantPuts, puts, "PutObject calls")
			assert.Equal(t, tt.wantDeletes, deletes, "DeleteObject calls")
			assert.Equal(t, tt.wantBodies, bucket.bodies())
		})
	}
}

// One file failing must not cost the others their upload or stop objects no
// longer upstream from being deleted.
func TestSyncFilesToDestinationKeepsGoingAfterAFileFails(t *testing.T) {
	tests := []struct {
		name string
		// unreadable is listed upstream but cannot be read from the filestore.
		unreadable   string
		putDeniedKey string
		wantErr      string
		wantAPIError string
		wantBodies   map[string]string
	}{
		{
			name:         "an upload that is refused",
			putDeniedKey: syncedKey("b.json"),
			wantErr:      "put object s3://destination-bucket/" + syncedKey("b.json"),
			wantAPIError: "AccessDenied",
			wantBodies: map[string]string{
				syncedKey("a.json"): "alpha",
				syncedKey("b.json"): "stale beta",
				syncedKey("c.json"): "gamma",
			},
		},
		{
			name:       "a file that cannot be read keeps its destination copy",
			unreadable: testStageDir + "b.json",
			wantErr:    "retrieve " + testStageDir + "b.json: file does not exist",
			wantBodies: map[string]string{
				syncedKey("a.json"): "alpha",
				syncedKey("b.json"): "stale beta",
				syncedKey("c.json"): "gamma",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			destination, bucket := newTestDestination(t, map[string]destinationObject{
				syncedKey("b.json"):    storedCopy("stale beta"),
				syncedKey("gone.json"): storedCopy("gone"),
			})
			bucket.putDeniedKey = tt.putDeniedKey
			store := &upstreamFiles{contents: map[string]string{
				testStageDir + "a.json": "alpha",
				testStageDir + "b.json": "beta",
				testStageDir + "c.json": "gamma",
			}}
			files := store.listing()
			if tt.unreadable != "" {
				delete(store.contents, tt.unreadable)
			}

			err := destination.SyncFilesToDestination(context.Background(), store, files)

			require.ErrorContains(t, err, "failed to sync 1 file(s)")
			require.ErrorContains(t, err, tt.wantErr)
			assert.NotContains(t, err.Error(), "a.json")
			assert.NotContains(t, err.Error(), "c.json")
			if tt.wantAPIError != "" {
				var apiErr smithy.APIError
				require.ErrorAs(t, err, &apiErr)
				assert.Equal(t, tt.wantAPIError, apiErr.ErrorCode())
			}
			_, _, deletes := bucket.requests()
			assert.Equal(t, []string{syncedKey("gone.json")}, deletes)
			assert.Equal(t, tt.wantBodies, bucket.bodies())
		})
	}
}

func TestSyncFilesToDestinationFailsWhenTheDestinationCannotBeListed(t *testing.T) {
	destination, bucket := newTestDestination(t, map[string]destinationObject{
		syncedKey("gone.json"): storedCopy("gone"),
	})
	bucket.listDenied = true
	store := &upstreamFiles{contents: map[string]string{testStageDir + "a.json": "alpha"}}

	err := destination.SyncFilesToDestination(context.Background(), store, store.listing())

	require.ErrorContains(t, err, `list objects s3://destination-bucket prefix "product/destination/stages/convert/"`)
	var apiErr smithy.APIError
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, "AccessDenied", apiErr.ErrorCode())
	heads, puts, deletes := bucket.requests()
	assert.Zero(t, store.retrieveCount())
	assert.Empty(t, heads)
	assert.Empty(t, puts)
	assert.Empty(t, deletes, "nothing may be deleted without knowing what is at the destination")
}

func TestSyncFilesToDestinationReportsARefusedDelete(t *testing.T) {
	destination, bucket := newTestDestination(t, map[string]destinationObject{
		syncedKey("gone.json"): storedCopy("gone"),
	})
	bucket.deleteDeniedKey = syncedKey("gone.json")
	store := &upstreamFiles{contents: map[string]string{
		testStageDir + "a.json": "alpha",
		testStageDir + "b.json": "beta",
	}}

	err := destination.SyncFilesToDestination(context.Background(), store, store.listing())

	require.ErrorContains(t, err, "failed to sync 1 file(s)")
	require.ErrorContains(t, err, "delete object s3://destination-bucket/"+syncedKey("gone.json"))
	var apiErr smithy.APIError
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, "AccessDenied", apiErr.ErrorCode())
	_, puts, deletes := bucket.requests()
	assert.Equal(t, []string{syncedKey("a.json"), syncedKey("b.json")}, puts)
	assert.Empty(t, deletes)
	assert.Equal(t, map[string]string{
		syncedKey("a.json"):    "alpha",
		syncedKey("b.json"):    "beta",
		syncedKey("gone.json"): "gone",
	}, bucket.bodies())
}

// A cancelled sync must stop reading files and must not delete: it has not
// finished, and the reconcile that cancelled it will run again.
func TestSyncFilesToDestinationStopsWhenCancelled(t *testing.T) {
	destination, bucket := newTestDestination(t, map[string]destinationObject{
		syncedKey("gone.json"): storedCopy("gone"),
	})
	destination.ConcurrentFiles = 2
	putsArrived := make(chan struct{}, 8)
	releasePuts := make(chan struct{})
	// Registered after the server's cleanup so it runs first and Close is not left waiting.
	t.Cleanup(func() { close(releasePuts) })
	bucket.holdPut = func() func() {
		putsArrived <- struct{}{}
		<-releasePuts
		return func() {}
	}
	contents := map[string]string{}
	for _, name := range []string{"a", "b", "c", "d", "e", "f"} {
		contents[testStageDir+name+".json"] = name
	}
	store := &upstreamFiles{contents: contents}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	syncErr := make(chan error, 1)
	go func() { syncErr <- destination.SyncFilesToDestination(ctx, store, store.listing()) }()
	for range destination.ConcurrentFiles {
		select {
		case <-putsArrived:
		case <-time.After(5 * time.Second):
			t.Fatal("uploads never started")
		}
	}
	cancel()

	var err error
	select {
	case err = <-syncErr:
	case <-time.After(5 * time.Second):
		t.Fatal("the sync did not return after cancellation")
	}

	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, "syncing to s3://destination-bucket/product/destination/stages/convert/ stopped")
	assert.Equal(t, destination.ConcurrentFiles, store.retrieveCount(), "only the files already started are read")
	_, _, deletes := bucket.requests()
	assert.Empty(t, deletes)
}

// The error becomes a condition message, so it names a bounded number of files.
func TestJoinFailures(t *testing.T) {
	failuresOf := func(count int) map[string]error {
		failures := map[string]error{}
		for i := range count {
			filePath := fmt.Sprintf("file-%02d.json", i)
			failures[filePath] = fmt.Errorf("retrieve %s: %w", filePath, errors.New("boom"))
		}
		return failures
	}

	tests := []struct {
		name     string
		failures map[string]error
		wantErr  string
	}{
		{name: "no failures is no error", failures: map[string]error{}},
		{
			name:     "a single failure is named",
			failures: map[string]error{"a.json": errors.New("retrieve a.json: boom")},
			wantErr:  "failed to sync 1 file(s): retrieve a.json: boom",
		},
		{
			name:     "failures up to the limit are all named",
			failures: failuresOf(maxReportedFailures),
			wantErr: "failed to sync 10 file(s): retrieve file-00.json: boom\n" +
				"retrieve file-01.json: boom\nretrieve file-02.json: boom\nretrieve file-03.json: boom\n" +
				"retrieve file-04.json: boom\nretrieve file-05.json: boom\nretrieve file-06.json: boom\n" +
				"retrieve file-07.json: boom\nretrieve file-08.json: boom\nretrieve file-09.json: boom",
		},
		{
			name:     "failures beyond the limit are counted, the first in key order named",
			failures: failuresOf(maxReportedFailures + 2),
			wantErr: "failed to sync 12 file(s): retrieve file-00.json: boom\n" +
				"retrieve file-01.json: boom\nretrieve file-02.json: boom\nretrieve file-03.json: boom\n" +
				"retrieve file-04.json: boom\nretrieve file-05.json: boom\nretrieve file-06.json: boom\n" +
				"retrieve file-07.json: boom\nretrieve file-08.json: boom\nretrieve file-09.json: boom\n" +
				"and 2 more not shown",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := joinFailures(tt.failures)

			if tt.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			assert.EqualError(t, err, tt.wantErr)
		})
	}
}

// Long errors stop the list before the count limit, so the message stays far
// below the condition limit, and the errors named can still be matched.
func TestJoinFailuresStopsAtTheByteBudget(t *testing.T) {
	errFirst := errors.New("first failure")
	longDetail := strings.Repeat("x", 3000)
	failures := map[string]error{"a.json": fmt.Errorf("retrieve a.json %s: %w", longDetail, errFirst)}
	for _, name := range []string{"b.json", "c.json", "d.json", "e.json"} {
		failures[name] = fmt.Errorf("retrieve %s %s", name, longDetail)
	}

	err := joinFailures(failures)

	require.ErrorIs(t, err, errFirst)
	assert.Contains(t, err.Error(), "failed to sync 5 file(s): retrieve a.json")
	assert.Contains(t, err.Error(), "retrieve b.json")
	assert.NotContains(t, err.Error(), "retrieve c.json")
	assert.True(t, strings.HasSuffix(err.Error(), "and 3 more not shown"), err.Error())
	assert.Less(t, len(err.Error()), maxReportedFailureBytes+100)
}

// A single failure is named even when it alone is over the budget.
func TestJoinFailuresNamesAtLeastOne(t *testing.T) {
	longDetail := strings.Repeat("x", maxReportedFailureBytes)
	failures := map[string]error{
		"a.json": fmt.Errorf("retrieve a.json %s", longDetail),
		"b.json": errors.New("retrieve b.json: boom"),
	}

	err := joinFailures(failures)

	require.ErrorContains(t, err, "failed to sync 2 file(s): retrieve a.json")
	assert.NotContains(t, err.Error(), "retrieve b.json")
	assert.True(t, strings.HasSuffix(err.Error(), "and 1 more not shown"), err.Error())
}

// overlapGate records the most calls in flight at once. Each call is held
// until want calls are in flight, so a working limit is always reached
// regardless of scheduling.
type overlapGate struct {
	want     int32
	inFlight atomic.Int32
	peak     atomic.Int32
	reached  chan struct{}
	release  sync.Once
}

func newOverlapGate(want int32) *overlapGate {
	return &overlapGate{want: want, reached: make(chan struct{})}
}

// enter blocks until want calls are in flight, or five seconds pass, and
// returns the func that ends the call.
func (g *overlapGate) enter() (done func()) {
	current := g.inFlight.Add(1)
	for {
		peak := g.peak.Load()
		if current <= peak || g.peak.CompareAndSwap(peak, current) {
			break
		}
	}
	if current >= g.want {
		g.release.Do(func() { close(g.reached) })
	}
	select {
	case <-g.reached:
	case <-time.After(5 * time.Second):
		// want calls never overlapped; let the rest finish so the peak assertion reports it.
		g.release.Do(func() { close(g.reached) })
	}
	return func() { g.inFlight.Add(-1) }
}

// holdingFiles holds every Retrieve in its gate.
type holdingFiles struct {
	*upstreamFiles
	gate *overlapGate
}

func (h *holdingFiles) Retrieve(ctx context.Context, filePath string) ([]byte, error) {
	done := h.gate.enter()
	defer done()
	return h.upstreamFiles.Retrieve(ctx, filePath)
}

func TestSyncFilesToDestinationHonoursConcurrencyLimit(t *testing.T) {
	tests := []struct {
		name     string
		limit    int
		wantPeak int32
	}{
		{name: "unset limit syncs one file at a time", limit: 0, wantPeak: 1},
		{name: "limit of one syncs one file at a time", limit: 1, wantPeak: 1},
		{name: "limit of four syncs four files at once", limit: 4, wantPeak: 4},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			destination, bucket := newTestDestination(t, map[string]destinationObject{})
			destination.ConcurrentFiles = tt.limit
			contents := map[string]string{}
			for _, name := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
				contents[testStageDir+name+".json"] = name
			}
			store := &holdingFiles{upstreamFiles: &upstreamFiles{contents: contents}, gate: newOverlapGate(tt.wantPeak)}
			putGate := newOverlapGate(tt.wantPeak)
			bucket.holdPut = putGate.enter

			err := destination.SyncFilesToDestination(context.Background(), store, store.listing())

			require.NoError(t, err)
			_, puts, _ := bucket.requests()
			assert.Len(t, puts, len(contents))
			assert.Equal(t, tt.wantPeak, store.gate.peak.Load(), "files read at once")
			assert.Equal(t, tt.wantPeak, putGate.peak.Load(), "files uploaded at once")
		})
	}
}
