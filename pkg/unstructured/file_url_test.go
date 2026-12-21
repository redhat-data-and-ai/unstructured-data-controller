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

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"

	"github.com/redhat-data-and-ai/unstructured-data-controller/api/v1alpha1"
)

func TestS3ObjectURL(t *testing.T) {
	minio := "http://minio:9000/"
	tests := []struct {
		name    string
		options s3.Options
		bucket  string
		key     string
		want    string
	}{
		{"AWS, path-style as the source client is configured", s3.Options{Region: "us-east-1", UsePathStyle: true},
			"docs", "a/b.pdf", "https://s3.us-east-1.amazonaws.com/docs/a/b.pdf"},
		{"AWS, virtual-hosted", s3.Options{Region: "us-east-1"},
			"docs", "a/b.pdf", "https://docs.s3.us-east-1.amazonaws.com/a/b.pdf"},
		{"a bucket with dots stays path-style over HTTPS", s3.Options{Region: "us-east-1"},
			"my.docs", "a/b.pdf", "https://s3.us-east-1.amazonaws.com/my.docs/a/b.pdf"},
		{"the China partition", s3.Options{Region: "cn-north-1", UsePathStyle: true},
			"docs", "a/b.pdf", "https://s3.cn-north-1.amazonaws.com.cn/docs/a/b.pdf"},
		{"a configured endpoint", s3.Options{Region: "us-east-1", BaseEndpoint: &minio, UsePathStyle: true},
			"docs", "a/b.pdf", "http://minio:9000/docs/a/b.pdf"},
		{"each key segment is escaped", s3.Options{Region: "us-east-1", UsePathStyle: true},
			"docs", "reports/Q1 #2.pdf", "https://s3.us-east-1.amazonaws.com/docs/reports/Q1%20%232.pdf"},
		// The client resolves its own requests the same way, so it can't list objects without a region either.
		{"no region gives no link, even with an endpoint", s3.Options{BaseEndpoint: &minio, UsePathStyle: true},
			"docs", "a/b.pdf", ""},
		{"no region and no endpoint gives no link", s3.Options{UsePathStyle: true}, "docs", "a/b.pdf", ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			source := S3BucketSource{S3Client: s3.New(test.options), Bucket: test.bucket}
			assert.Equal(t, test.want, source.objectURL(t.Context(), test.key))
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
		{"credentials in the repo URL are left out",
			GitSource{Provider: v1alpha1.GitProviderGitLab, //nolint:gosec // G101: fake credentials to test redaction.
				RepoURL: "https://user:secret@gitlab.com/org/proj.git", Revision: "main"},
			"https://gitlab.com/org/proj/-/blob/main/docs/Q1%20%232.md"},
		{"an SSH repo gives no link",
			GitSource{Provider: v1alpha1.GitProviderGitLab, RepoURL: "ssh://git@gitlab.com/org/proj.git", Revision: "main"}, ""},
		{"an scp-style repo gives no link",
			GitSource{Provider: v1alpha1.GitProviderGitLab, RepoURL: "git@gitlab.com:org/proj.git", Revision: "main"}, ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, test.source.fileURL("docs/Q1 #2.md"))
		})
	}
}
