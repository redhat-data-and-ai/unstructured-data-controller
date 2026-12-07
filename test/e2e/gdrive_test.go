//go:build e2e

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

package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path"
	"strings"
	"testing"

	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive/google"
)

// The Google Drive tests crawl static fixtures in a real Drive, so they need
// the key JSON of a service account that can read them. Without it they skip.
const (
	gdriveCredentialsEnv = "GDRIVE_E2E_SA_JSON"
	// Relative to the repository root, where the suite's setup changes to.
	gdriveRootsFile  = "test/e2e/testdata/gdrive/roots.json"
	gdriveMaxRetries = 3
	gdriveSkipFolder = "skip-me"
)

// gdriveRoots holds the IDs of the fixture folders crawled as roots.
type gdriveRoots struct {
	// Scenarios holds one folder per scenario.
	Scenarios string `json:"scenarios"`
	// UnsharedRoot is a folder the service account cannot read.
	UnsharedRoot string `json:"unsharedRoot"`
	// OverlapRoot is a folder inside Scenarios, so it is crawled twice.
	OverlapRoot string `json:"overlapRoot"`
	// SecondRoot is outside Scenarios and holds a shortcut to the same
	// target as a shortcut inside OverlapRoot.
	SecondRoot string `json:"secondRoot"`
	// RevocableRoot is shared with the service account directly.
	RevocableRoot string `json:"revocableRoot"`
}

// expectedItem is a crawl record expected at a name path below a root.
type expectedItem struct {
	path   string
	kind   string
	status string
	reason string
}

// gdriveScenario lists what crawling one scenario folder must produce.
type gdriveScenario struct {
	name  string
	items []expectedItem
	// absent names must not appear anywhere under the scenario.
	absent []string
	// counts is how many records with a given name the scenario has, where
	// the crawler records an item once per path or once in all.
	counts map[string]int
}

func expectFile(namePath string) expectedItem {
	return expectedItem{path: namePath, kind: gdrive.KindFile, status: gdrive.StatusSuccessful}
}

func expectFolder(namePath string) expectedItem {
	return expectedItem{path: namePath, kind: gdrive.KindFolder, status: gdrive.StatusSuccessful}
}

func expectShortcut(namePath string) expectedItem {
	return expectedItem{path: namePath, kind: gdrive.KindShortcut, status: gdrive.StatusSuccessful}
}

func deniedShortcut(namePath string) expectedItem {
	return expectedItem{
		path: namePath, kind: gdrive.KindShortcut,
		status: gdrive.StatusInaccessible, reason: gdrive.ReasonTargetDenied,
	}
}

func limitedFolder(namePath string) expectedItem {
	return expectedItem{
		path: namePath, kind: gdrive.KindFolder,
		status: gdrive.StatusInaccessible, reason: gdrive.ReasonLimitedAccess,
	}
}

// gdriveScenarios mirrors the fixture folders under the Scenarios root,
// crawled with gdriveSkipFolder in the skip list.
var gdriveScenarios = []gdriveScenario{
	{
		name: "01-workspace-files",
		items: []expectedItem{
			expectFolder("01-workspace-files"),
			expectFile("01-workspace-files/plan doc"),
			expectFile("01-workspace-files/budget sheet"),
			expectFile("01-workspace-files/deck"),
		},
	},
	{
		name: "02-uploaded-files",
		items: []expectedItem{
			expectFile("02-uploaded-files/notes.txt"),
			expectFile("02-uploaded-files/data.csv"),
			expectFile("02-uploaded-files/sample.pdf"),
		},
	},
	{
		name: "03-filename-edge-cases",
		items: []expectedItem{
			expectFile("03-filename-edge-cases/report.final.v2.txt"),
			expectFile("03-filename-edge-cases/résumé 'quoted' & ünïcödé.txt"),
			expectFile("03-filename-edge-cases/README"),
			expectFile("03-filename-edge-cases/uploaded.json"),
			expectFile("03-filename-edge-cases/empty.txt"),
		},
	},
	{
		// The crawler records a Form like any file; refusing to download
		// it happens when the content is fetched.
		name:  "04-not-downloadable",
		items: []expectedItem{expectFile("04-not-downloadable/survey form")},
	},
	{
		name: "05-nested-folders",
		items: []expectedItem{
			expectFile("05-nested-folders/file-l1.txt"),
			expectFolder("05-nested-folders/level-2"),
			expectFile("05-nested-folders/level-2/file-l2.txt"),
			expectFile("05-nested-folders/level-2/level-3/file-l3.txt"),
			expectFile("05-nested-folders/level-2/level-3/level-4/file-l4.txt"),
			expectFolder("05-nested-folders/level-2/level-3/level-4/level-5"),
			expectFile("05-nested-folders/level-2/level-3/level-4/level-5/file-l5.txt"),
			expectShortcut("05-nested-folders/level-2/level-3/level-4/level-5/deep link to readable"),
			expectFile("05-nested-folders/level-2/level-3/level-4/level-5/05-deep-readable.txt"),
			deniedShortcut("05-nested-folders/level-2/level-3/level-4/level-5/deep link to hidden"),
		},
		absent: []string{"05-deep-hidden.txt"},
	},
	{
		// Recorded as successful, not as the "empty folder" skip it was.
		name:  "06-empty-folder",
		items: []expectedItem{expectFolder("06-empty-folder/empty")},
	},
	{
		name: "07-skip-list",
		items: []expectedItem{
			{
				path: "07-skip-list/skip-me", kind: gdrive.KindFolder,
				status: gdrive.StatusSkipped, reason: gdrive.ReasonSkipList,
			},
			expectShortcut("07-skip-list/links/link to skipped folder"),
			{
				path: "07-skip-list/links/skip-me", kind: gdrive.KindFolder,
				status: gdrive.StatusSkipped, reason: gdrive.ReasonSkipList,
			},
		},
		absent: []string{"skipped.txt", "skipped-inner.txt", "skipped-target.txt"},
	},
	{
		name: "08-shortcut-target-not-shared",
		items: []expectedItem{
			deniedShortcut("08-shortcut-target-not-shared/link to hidden file"),
			deniedShortcut("08-shortcut-target-not-shared/link to hidden folder"),
			deniedShortcut("08-shortcut-target-not-shared/second link to hidden file"),
		},
		absent: []string{"08-hidden.txt", "08-hidden-folder", "08-inside-hidden.txt"},
	},
	{
		// A service account is not a member of the domain.
		name:   "09-shortcut-target-domain-shared",
		items:  []expectedItem{deniedShortcut("09-shortcut-target-domain-shared/link to domain file")},
		absent: []string{"09-domain-shared.txt"},
	},
	{
		name: "10-shortcut-target-shared-outside-root",
		items: []expectedItem{
			expectShortcut("10-shortcut-target-shared-outside-root/link to readable file"),
			expectFile("10-shortcut-target-shared-outside-root/10-readable.txt"),
			expectShortcut("10-shortcut-target-shared-outside-root/link to readable folder"),
			expectFolder("10-shortcut-target-shared-outside-root/10-readable-folder"),
			expectFile("10-shortcut-target-shared-outside-root/10-readable-folder/10-inside-readable.txt"),
		},
	},
	{
		name: "11-shortcut-target-inside-root",
		items: []expectedItem{
			expectFile("11-shortcut-target-inside-root/target.txt"),
			expectFile("11-shortcut-target-inside-root/inside doc"),
			expectShortcut("11-shortcut-target-inside-root/links/link to target file"),
			expectShortcut("11-shortcut-target-inside-root/links/link to target folder"),
			expectShortcut("11-shortcut-target-inside-root/links/link to inside doc"),
		},
		// Files are recorded once per path, a folder's contents only once.
		counts: map[string]int{"target.txt": 2, "inside doc": 2, "target-folder": 1, "inside-target-folder.txt": 1},
	},
	{
		name: "12-shortcut-cycle",
		// Which cycle folder is reached first, and so becomes the other's
		// parent, depends on listing order, so the cycle is checked by name.
		items: []expectedItem{expectShortcut("12-shortcut-cycle/link to own folder")},
		counts: map[string]int{
			"12-shortcut-cycle": 1, "folder-a": 1, "folder-b": 1,
			"link to folder a": 1, "link to folder b": 1,
		},
	},
	{
		name:   "13-limited-access-folder",
		items:  []expectedItem{limitedFolder("13-limited-access-folder/restricted")},
		absent: []string{"inside-restricted.txt"},
	},
	{
		// Whether the content can be downloaded is checked separately.
		name:  "14-download-restricted",
		items: []expectedItem{expectFile("14-download-restricted/restricted-download.txt")},
	},
	{
		// The trashed target itself is not asserted: the crawler does not
		// check trashed and records it as a live file.
		name: "15-shortcut-to-trashed-target",
		items: []expectedItem{{
			path: "15-shortcut-to-trashed-target/link to trashed file", kind: gdrive.KindShortcut,
			status: gdrive.StatusSkipped, reason: gdrive.ReasonTargetTrashed,
		}},
		absent: []string{"15-trashed.txt"},
	},
	{
		name: "17-overlapping-roots",
		items: []expectedItem{
			expectFile("17-overlapping-roots/sub/overlap.txt"),
			expectShortcut("17-overlapping-roots/sub/link a to shared target"),
			expectFile("17-overlapping-roots/sub/17-shared-target.txt"),
		},
	},
	{
		// Exercised by hand: share the target, then crawl again.
		name:  "19-fix-sharing",
		items: []expectedItem{deniedShortcut("19-fix-sharing/link to file to be shared")},
	},
	{
		name:  "20-soft-delete-trash",
		items: []expectedItem{expectFile("20-soft-delete-trash/trash-me.txt")},
	},
	{
		name:  "21-soft-delete-move",
		items: []expectedItem{expectFile("21-soft-delete-move/move-me.txt")},
	},
	{
		name:  "22-edit-file",
		items: []expectedItem{expectFile("22-edit-file/edit-me.txt")},
	},
	{
		name: "23-revoke-shared-target",
		items: []expectedItem{
			expectShortcut("23-revoke-shared-target/link to revocable file"),
			expectFile("23-revoke-shared-target/23-revocable.txt"),
		},
	},
	{
		name: "24-skip-list-change",
		items: []expectedItem{{
			path: "24-skip-list-change/skip-me", kind: gdrive.KindFolder,
			status: gdrive.StatusSkipped, reason: gdrive.ReasonSkipList,
		}},
		absent: []string{"toggled.txt"},
	},
	{
		name:   "26-fix-limited-access",
		items:  []expectedItem{limitedFolder("26-fix-limited-access/restricted")},
		absent: []string{"fix-me.txt"},
	},
	{
		name: "27-same-target-two-trees",
		items: []expectedItem{
			expectShortcut("27-same-target-two-trees/tree-a/deep/link to shared file"),
			expectShortcut("27-same-target-two-trees/tree-a/deep/link to shared folder"),
			deniedShortcut("27-same-target-two-trees/tree-a/deep/link to hidden file"),
			expectShortcut("27-same-target-two-trees/tree-b/deep/link to shared file"),
			expectShortcut("27-same-target-two-trees/tree-b/deep/link to shared folder"),
			deniedShortcut("27-same-target-two-trees/tree-b/deep/link to hidden file"),
		},
		absent: []string{"27-hidden.txt"},
		counts: map[string]int{"27-shared.txt": 2, "27-shared-folder": 1, "27-inside-shared.txt": 1},
	},
	{
		name: "28-recursion-through-shortcuts",
		items: []expectedItem{
			expectShortcut("28-recursion-through-shortcuts/link to f1"),
			expectFolder("28-recursion-through-shortcuts/28-f1"),
			expectShortcut("28-recursion-through-shortcuts/28-f1/link to f2"),
			expectFolder("28-recursion-through-shortcuts/28-f1/28-f2"),
			expectFile("28-recursion-through-shortcuts/28-f1/28-f2/f2-file.txt"),
			deniedShortcut("28-recursion-through-shortcuts/28-f1/28-f2/link to hidden"),
		},
		absent: []string{"28-hidden.txt"},
	},
	{
		// The nearest Drive gets to an unreadable shortcut: one inside a
		// folder the service account cannot list.
		name:   "29-shortcut-in-limited-access-folder",
		items:  []expectedItem{limitedFolder("29-shortcut-in-limited-access-folder/restricted")},
		absent: []string{"hidden link", "29-target.txt"},
	},
	{
		// Drive answers 404 for a deleted target, as for an unshared one.
		name:   "30-shortcut-to-deleted-target",
		items:  []expectedItem{deniedShortcut("30-shortcut-to-deleted-target/link to deleted file")},
		absent: []string{"30-deleted.txt"},
	},
}

// downloadCases are files whose content must download, keyed by name path.
var downloadCases = []string{
	"01-workspace-files/plan doc",
	"01-workspace-files/budget sheet",
	"01-workspace-files/deck",
	"02-uploaded-files/notes.txt",
	"02-uploaded-files/data.csv",
	"02-uploaded-files/sample.pdf",
	"03-filename-edge-cases/README",
	"03-filename-edge-cases/uploaded.json",
}

func TestGoogleDriveCrawler(t *testing.T) {
	credentials := os.Getenv(gdriveCredentialsEnv)
	if credentials == "" {
		t.Skipf("%s is not set", gdriveCredentialsEnv)
	}

	feature := features.New("Google Drive crawler").WithLabel("area", "gdrive")

	var client *gdrive.Client
	var roots gdriveRoots
	var crawled map[string][]gdrive.CrawlRecord

	feature.Setup(func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
		googleClient, err := google.NewClientFromJSON(ctx, []byte(credentials))
		if err != nil {
			t.Fatalf("creating Google client: %v", err)
		}
		// Crawling never expands groups, so the same client stands in for
		// the group reader.
		client, err = gdrive.NewClient(googleClient, googleClient, nil, nil)
		if err != nil {
			t.Fatalf("creating gdrive client: %v", err)
		}

		data, err := os.ReadFile(gdriveRootsFile)
		if err != nil {
			t.Fatalf("reading %s: %v", gdriveRootsFile, err)
		}
		if err := json.Unmarshal(data, &roots); err != nil {
			t.Fatalf("parsing %s: %v", gdriveRootsFile, err)
		}
		if roots.Scenarios == "" {
			t.Skipf("no fixture folders are configured in %s", gdriveRootsFile)
		}

		result, err := client.CrawlFolder(ctx, roots.Scenarios, []string{gdriveSkipFolder}, gdriveMaxRetries)
		if err != nil {
			t.Fatalf("crawling the scenarios root: %v", err)
		}
		crawled = indexByPath(result.Records, roots.Scenarios)
		return ctx
	})

	feature.Assess("every scenario folder crawls as expected",
		func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			for _, scenario := range gdriveScenarios {
				t.Run(scenario.name, func(t *testing.T) {
					assertScenario(t, crawled, scenario)
				})
			}
			return ctx
		})

	feature.Assess("a root the service account cannot read is refused",
		func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			result, err := client.CrawlFolder(ctx, roots.UnsharedRoot, nil, gdriveMaxRetries)
			if err == nil {
				t.Fatalf("crawling an unshared root returned %d records, want an error", len(result.Records))
			}
			if !google.IsAccessDenied(err) {
				t.Errorf("unshared root error %v must classify as access denied", err)
			}
			return ctx
		})

	feature.Assess("an invalid folder ID is rejected before any Drive call",
		func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			if _, err := gdrive.FolderIDFromURL("abc'def"); !errors.Is(err, gdrive.ErrInvalidID) {
				t.Errorf("FolderIDFromURL error = %v, want ErrInvalidID", err)
			}
			return ctx
		})

	feature.Assess("overlapping and extra roots reach the same items",
		func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			overlap := crawlRoot(ctx, t, client, roots.OverlapRoot)
			requireItem(t, overlap, expectFile("overlap.txt"))
			requireItem(t, overlap, expectShortcut("link a to shared target"))
			requireItem(t, overlap, expectFile("17-shared-target.txt"))

			second := crawlRoot(ctx, t, client, roots.SecondRoot)
			requireItem(t, second, expectShortcut("link b to shared target"))
			requireItem(t, second, expectFile("17-shared-target.txt"))

			revocable := crawlRoot(ctx, t, client, roots.RevocableRoot)
			requireItem(t, revocable, expectFile("in-revocable-root.txt"))
			return ctx
		})

	feature.Assess("without the skip list the skipped folders are crawled",
		func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			unskipped := crawlRoot(ctx, t, client, roots.Scenarios)
			requireItem(t, unskipped, expectFolder("24-skip-list-change/skip-me"))
			requireItem(t, unskipped, expectFile("24-skip-list-change/skip-me/toggled.txt"))
			requireItem(t, unskipped, expectFile("07-skip-list/skip-me/skipped.txt"))
			requireItem(t, unskipped, expectFile("07-skip-list/skip-me/inner/skipped-inner.txt"))
			return ctx
		})

	feature.Assess("file content downloads",
		func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			for _, namePath := range downloadCases {
				t.Run(namePath, func(t *testing.T) {
					content := download(ctx, t, client, crawled, namePath)
					if len(content) == 0 {
						t.Errorf("%s downloaded empty", namePath)
					}
				})
			}

			t.Run("an empty file downloads as empty", func(t *testing.T) {
				if content := download(ctx, t, client, crawled, "03-filename-edge-cases/empty.txt"); len(content) != 0 {
					t.Errorf("empty.txt downloaded %d bytes", len(content))
				}
			})

			t.Run("a Form cannot be downloaded", func(t *testing.T) {
				form := onlyRecord(t, crawled, "04-not-downloadable/survey form")
				if _, err := client.DownloadFile(ctx, form.FileID, gdriveMaxRetries); !errors.Is(err, google.ErrNotDownloadable) {
					t.Errorf("downloading a Form returned %v, want ErrNotDownloadable", err)
				}
			})

			t.Run("a download-restricted file is refused to a reader", func(t *testing.T) {
				restricted := onlyRecord(t, crawled, "14-download-restricted/restricted-download.txt")
				reader, err := client.DownloadFile(ctx, restricted.FileID, gdriveMaxRetries)
				if err == nil {
					if closeErr := reader.Close(); closeErr != nil {
						t.Errorf("closing download: %v", closeErr)
					}
					t.Fatal("downloading a download-restricted file succeeded, want access denied")
				}
				if !google.IsAccessDenied(err) {
					t.Errorf("download-restricted error %v must classify as access denied", err)
				}
			})
			return ctx
		})

	testenv.Test(t, feature.Feature())
}

// indexByPath keys records by their name path below rootID, such as
// "05-nested-folders/level-2/file-l2.txt". The root itself is "".
func indexByPath(records []gdrive.CrawlRecord, rootID string) map[string][]gdrive.CrawlRecord {
	folderNames := map[string]string{}
	folderParents := map[string]string{}
	for _, record := range records {
		if record.Kind == gdrive.KindFolder {
			folderNames[record.FileID] = record.FileName
			folderParents[record.FileID] = record.ParentFolderID
		}
	}
	var folderPath func(folderID string) string
	folderPath = func(folderID string) string {
		if folderID == rootID || folderID == "" {
			return ""
		}
		return path.Join(folderPath(folderParents[folderID]), folderNames[folderID])
	}

	byPath := map[string][]gdrive.CrawlRecord{}
	for _, record := range records {
		namePath := path.Join(folderPath(record.ParentFolderID), record.FileName)
		if record.FileID == rootID {
			namePath = ""
		}
		byPath[namePath] = append(byPath[namePath], record)
	}
	return byPath
}

func crawlRoot(
	ctx context.Context, t *testing.T, client *gdrive.Client, rootID string,
) map[string][]gdrive.CrawlRecord {
	t.Helper()
	result, err := client.CrawlFolder(ctx, rootID, nil, gdriveMaxRetries)
	if err != nil {
		t.Fatalf("crawling root %s: %v", rootID, err)
	}
	return indexByPath(result.Records, rootID)
}

func requireItem(t *testing.T, crawled map[string][]gdrive.CrawlRecord, want expectedItem) {
	t.Helper()
	records := crawled[want.path]
	if len(records) == 0 {
		t.Errorf("no record at %q", want.path)
		return
	}
	for _, record := range records {
		if record.Kind != want.kind || record.Status != want.status || record.Reason != want.reason {
			t.Errorf("%q = {kind %q, status %q, reason %q}, want {%q, %q, %q}",
				want.path, record.Kind, record.Status, record.Reason, want.kind, want.status, want.reason)
		}
	}
}

func assertScenario(t *testing.T, crawled map[string][]gdrive.CrawlRecord, scenario gdriveScenario) {
	t.Helper()
	for _, item := range scenario.items {
		requireItem(t, crawled, item)
	}

	nameCounts := map[string]int{}
	for namePath, records := range crawled {
		if namePath == scenario.name || strings.HasPrefix(namePath, scenario.name+"/") {
			nameCounts[path.Base(namePath)] += len(records)
		}
	}
	for _, name := range scenario.absent {
		if nameCounts[name] != 0 {
			t.Errorf("%q must not be crawled, found %d records", name, nameCounts[name])
		}
	}
	for name, want := range scenario.counts {
		if nameCounts[name] != want {
			t.Errorf("%q has %d records, want %d", name, nameCounts[name], want)
		}
	}
}

func onlyRecord(t *testing.T, crawled map[string][]gdrive.CrawlRecord, namePath string) gdrive.CrawlRecord {
	t.Helper()
	records := crawled[namePath]
	if len(records) != 1 {
		t.Fatalf("%q has %d records, want 1", namePath, len(records))
	}
	return records[0]
}

func download(
	ctx context.Context, t *testing.T, client *gdrive.Client, crawled map[string][]gdrive.CrawlRecord, namePath string,
) []byte {
	t.Helper()
	record := onlyRecord(t, crawled, namePath)
	reader, err := client.DownloadFile(ctx, record.FileID, gdriveMaxRetries)
	if err != nil {
		t.Fatalf("downloading %q: %v", namePath, err)
	}
	defer func() {
		if closeErr := reader.Close(); closeErr != nil {
			t.Errorf("closing download of %q: %v", namePath, closeErr)
		}
	}()
	content, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("reading %q: %v", namePath, err)
	}
	return content
}
