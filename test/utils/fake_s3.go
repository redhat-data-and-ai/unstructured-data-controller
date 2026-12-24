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

package utils

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// FakeS3 is an in-memory S3 endpoint for unit tests. It serves path-style
// GetObject, HeadObject and PutObject requests.
type FakeS3 struct {
	t        *testing.T
	mu       sync.Mutex
	objects  map[string][]byte
	denyPuts bool
}

// NewFakeS3 starts a FakeS3 that stops when the test ends, and returns it with
// a client that sends every request to it.
func NewFakeS3(t *testing.T) (*FakeS3, *s3.Client) {
	t.Helper()
	fake := &FakeS3{t: t, objects: map[string][]byte{}}
	server := httptest.NewServer(fake)
	t.Cleanup(server.Close)
	client := s3.New(s3.Options{
		BaseEndpoint: aws.String(server.URL),
		UsePathStyle: true,
		Region:       "us-east-1",
		Credentials:  aws.AnonymousCredentials{},
	})
	return fake, client
}

// Object returns the content of key in bucket, and whether it exists.
func (f *FakeS3) Object(bucket, key string) ([]byte, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	content, ok := f.objects[bucket+"/"+key]
	return content, ok
}

// SetObject stores content as key in bucket.
func (f *FakeS3) SetObject(bucket, key string, content []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.objects[bucket+"/"+key] = content
}

// DenyPuts makes every later PutObject fail with 403 AccessDenied.
func (f *FakeS3) DenyPuts() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.denyPuts = true
}

func (f *FakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimPrefix(r.URL.Path, "/")
	f.mu.Lock()
	defer f.mu.Unlock()
	switch r.Method {
	case http.MethodPut:
		content, err := io.ReadAll(r.Body)
		if err != nil {
			f.t.Errorf("reading PutObject body for %s: %v", name, err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if f.denyPuts {
			f.writeError(w, http.StatusForbidden, "AccessDenied")
			return
		}
		f.objects[name] = content
	case http.MethodGet, http.MethodHead:
		content, ok := f.objects[name]
		if !ok {
			f.writeError(w, http.StatusNotFound, "NoSuchKey")
			return
		}
		// net/http drops the body of a HEAD response.
		if _, err := w.Write(content); err != nil {
			f.t.Errorf("writing %s: %v", name, err)
		}
	default:
		f.t.Errorf("unexpected %s %s", r.Method, r.URL)
		w.WriteHeader(http.StatusNotImplemented)
	}
}

// writeError replies with an S3 error document, which the SDK turns into a
// typed error such as *types.NoSuchKey.
func (f *FakeS3) writeError(w http.ResponseWriter, status int, code string) {
	w.WriteHeader(status)
	if _, err := io.WriteString(w, "<Error><Code>"+code+"</Code></Error>"); err != nil {
		f.t.Errorf("writing %s error: %v", code, err)
	}
}
