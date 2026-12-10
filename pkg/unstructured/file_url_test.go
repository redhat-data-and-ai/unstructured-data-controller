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
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/redhat-data-and-ai/unstructured-data-controller/api/v1alpha1"
)

func TestS3ObjectURL(t *testing.T) {
	tests := []struct {
		name   string
		source S3BucketSource
		key    string
		want   string
	}{
		{"AWS, virtual-hosted", S3BucketSource{Bucket: "docs", Region: "us-east-1"}, "a/b.pdf",
			"https://docs.s3.us-east-1.amazonaws.com/a/b.pdf"},
		{"a configured endpoint wins, path-style",
			S3BucketSource{Bucket: "docs", Region: "us-east-1", Endpoint: "http://minio:9000/"}, "a/b.pdf",
			"http://minio:9000/docs/a/b.pdf"},
		{"each key segment is escaped", S3BucketSource{Bucket: "docs", Region: "us-east-1"}, "reports/Q1 #2.pdf",
			"https://docs.s3.us-east-1.amazonaws.com/reports/Q1%20%232.pdf"},
		{"no region and no endpoint gives no link", S3BucketSource{Bucket: "docs"}, "a/b.pdf", ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, test.source.objectURL(test.key))
		})
	}
}

func TestGitFileURL(t *testing.T) {
	tests := []struct {
		name   string
		source GitSource
		want   string
	}{
		{"GitLab, .git suffix trimmed",
			GitSource{Provider: v1alpha1.GitProviderGitLab, RepoURL: "https://gitlab.com/org/proj.git", Revision: "main"},
			"https://gitlab.com/org/proj/-/blob/main/docs/Q1%20%232.md"},
		{"no provider gives no link, since the route is GitLab's",
			GitSource{RepoURL: "https://github.com/org/proj.git", Revision: "main"}, ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, test.source.fileURL("docs/Q1 #2.md"))
		})
	}
}
