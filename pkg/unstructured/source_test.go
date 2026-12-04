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

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive"
)

// Garbage collection deletes every stored file the crawl did not see, so it
// must only run when nothing went unread: a folder the crawl could not list
// would otherwise have all its files deleted although they still exist.
func TestUnreadableItems(t *testing.T) {
	complete := &gdrive.CrawlResult{Records: []gdrive.CrawlRecord{{FileID: "file-1", Status: "successful"}}}

	tests := []struct {
		name        string
		failedRoots []FailedRootFolder
		crawls      []*gdrive.CrawlResult
		want        int
	}{
		{name: "a complete crawl leaves nothing unread", crawls: []*gdrive.CrawlResult{complete}, want: 0},
		{
			name:        "a root folder that failed to crawl",
			failedRoots: []FailedRootFolder{{FolderID: "root-2", Error: "404"}},
			crawls:      []*gdrive.CrawlResult{complete},
			want:        1,
		},
		{
			name: "a subfolder that could not be listed",
			crawls: []*gdrive.CrawlResult{{InaccessibleItems: gdrive.InaccessibleItems{
				Folders: []gdrive.InaccessibleFolder{{FolderID: "sub"}},
			}}},
			want: 1,
		},
		{
			name: "a file and both kinds of shortcut target",
			crawls: []*gdrive.CrawlResult{{InaccessibleItems: gdrive.InaccessibleItems{
				Files:                 []gdrive.InaccessibleFile{{FileID: "f"}},
				ShortcutTargetFolders: []gdrive.InaccessibleShortcutFolder{{TargetFolderID: "t"}},
				ShortcutTargetFiles:   []gdrive.InaccessibleShortcutFile{{TargetFileID: "u"}},
			}}},
			want: 3,
		},
		{name: "no roots crawled and none failed", want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, unreadableItems(tt.failedRoots, tt.crawls))
		})
	}
}
