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

package tools

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/docling"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/snowflake"
)

func TestCitedPages(t *testing.T) {
	pages, dropped := citedPages([]docling.Region{
		{PageNo: 3, BBox: [4]float64{0, 0, 1, 1}, Image: "stages/convert/f.pdf.page-3.png"},
		{PageNo: 1, BBox: [4]float64{0, 0, 1, 1}, Image: "stages/convert/f.pdf.page-1.png"},
		// Same page again, which is the common case: a chunk is several
		// blocks and most of them sit on one page.
		{PageNo: 1, BBox: [4]float64{0, 0, 1, 1}, Image: "stages/convert/f.pdf.page-1.png"},
	})

	require.Len(t, pages, 2)
	assert.Zero(t, dropped)
	assert.Equal(t, 1, pages[0].pageNo, "ascending, so the caller sees the first page first")
	assert.Equal(t, 3, pages[1].pageNo)
	assert.Equal(t, "stages/convert/f.pdf.page-1.png", pages[0].image)
}

// Most input formats render no pages, and the writer leaves Image empty for
// those. Returning a page for one would send the reader after a 404.
func TestCitedPages_SkipsRegionsWithNoImage(t *testing.T) {
	pages, _ := citedPages([]docling.Region{
		{PageNo: 1, Image: ""},
		{PageNo: 2, Image: "stages/convert/f.pdf.page-2.png"},
	})

	require.Len(t, pages, 1)
	assert.Equal(t, 2, pages[0].pageNo)
}

func TestCitedPages_NoRegions(t *testing.T) {
	pages, dropped := citedPages(nil)
	assert.Empty(t, pages)
	assert.Zero(t, dropped)

	pages, _ = citedPages([]docling.Region{{PageNo: 1, Image: ""}})
	assert.Empty(t, pages)
}

// A chunk covers a handful of pages. A larger number means the regions are
// wrong, and the cost of being wrong is one S3 read and one crop per page.
// The count comes back so the caller can say so rather than present a
// truncated citation as a whole one.
func TestCitedPages_BoundsTheNumberOfImages(t *testing.T) {
	regions := make([]docling.Region, 0, maxCitationPages*2)
	for pageNo := 1; pageNo <= maxCitationPages*2; pageNo++ {
		regions = append(regions, docling.Region{PageNo: pageNo, Image: "stages/convert/f.pdf.png"})
	}

	pages, dropped := citedPages(regions)

	assert.Len(t, pages, maxCitationPages)
	assert.Equal(t, maxCitationPages, dropped)
	assert.Equal(t, 1, pages[0].pageNo, "kept from the start, so the bound drops the tail")
}

func TestDecodeRegions(t *testing.T) {
	raw := json.RawMessage(`[{"pageNo":2,"bbox":[0.1,0.2,0.3,0.4],"image":"stages/convert/f.pdf.page-2.png"}]`)

	regions, err := decodeRegions(raw)

	require.NoError(t, err)
	require.Len(t, regions, 1)
	assert.Equal(t, 2, regions[0].PageNo)
	assert.Equal(t, "stages/convert/f.pdf.page-2.png", regions[0].Image)
	assert.InDelta(t, 0.1, regions[0].BBox[0], 1e-9)
}

// A chunk embedded before citations existed has no regions column at all.
func TestDecodeRegions_Absent(t *testing.T) {
	regions, err := decodeRegions(nil)

	require.NoError(t, err)
	assert.Empty(t, regions)
}

func TestDecodeRegions_Malformed(t *testing.T) {
	_, err := decodeRegions(json.RawMessage(`{"not":"an array"}`))

	require.Error(t, err)
	assert.Contains(t, err.Error(), "decoding regions")
}

func TestPageList(t *testing.T) {
	assert.Equal(t, "1, 4", pageList([]citedPage{{pageNo: 1}, {pageNo: 4}}))
}

func TestPageNumbers(t *testing.T) {
	assert.Equal(t, "2, 7", pageNumbers([]int{2, 7}))
	assert.Empty(t, pageNumbers(nil))
}

// The key comes out of a warehouse column and is joined onto the pipeline's
// own prefix, so one that walks upwards reads another product's data out of
// the same bucket. Refused before any request is made, so a nil s3Client is
// enough to prove it never got that far.
func TestFetchRefusesAKeyThatIsNotAPlainRelativePath(t *testing.T) {
	destination := &destinationClient{bucket: "shared", prefix: "my-product/destination"}

	for _, key := range []string{
		"",
		"../other-product/destination/stages/convert/secret.pdf.page-1.png",
		"stages/convert/../../../other-product/secret.pdf.page-1.png",
		"/etc/passwd",
		"./stages/convert/f.pdf.page-1.png",
	} {
		_, err := destination.fetch(t.Context(), key)

		require.Error(t, err, "key %q", key)
		assert.Contains(t, err.Error(), "not a plain relative path")
	}
}

// citationMode is the switch the whole feature hangs on: an omitted mode has
// to mean the highlighted full page, and a mode nobody recognises has to be
// refused rather than quietly treated as the default.
func TestCitationMode(t *testing.T) {
	tests := []struct {
		name    string
		in      string
		want    string
		wantErr string
	}{
		{name: "omitted defaults to highlight", in: "", want: modeHighlight},
		{name: "explicitly highlight", in: "highlight", want: modeHighlight},
		{name: "explicitly crop", in: "crop", want: modeCrop},
		{name: "case is not the caller's problem", in: "Crop", want: modeCrop},
		{name: "surrounding space is trimmed", in: "  highlight ", want: modeHighlight},
		{name: "a misspelling is refused", in: "cropped", wantErr: `mode "cropped" is not`},
		{name: "the old boolean is refused", in: "true", wantErr: `mode "true" is not`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := citationMode(test.in)

			if test.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), test.wantErr)
				assert.Empty(t, got)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.want, got)
		})
	}
}

// fakeChunkLookup answers each view from canned rows and records which views
// were asked, so the fallback order is visible.
type fakeChunkLookup struct {
	embeddingsChunk *snowflake.ChunkResult
	embeddingsErr   error
	chunksChunk     *snowflake.ChunkResult
	chunksErr       error

	asked []string
}

func (f *fakeChunkLookup) inEmbeddings(context.Context, snowflake.Table, string) (*snowflake.ChunkResult, error) {
	f.asked = append(f.asked, "embeddings")
	return f.embeddingsChunk, f.embeddingsErr
}

func (f *fakeChunkLookup) inChunks(context.Context, snowflake.Table, string) (*snowflake.ChunkResult, error) {
	f.asked = append(f.asked, "chunks")
	return f.chunksChunk, f.chunksErr
}

func TestFindCitationChunk(t *testing.T) {
	embeddingsTable := snowflake.Table{Database: "DOCS_DB", Schema: "MARTS", Name: "EMBEDDINGS_MV"}
	chunksTable := &snowflake.Table{Database: "DOCS_DB", Schema: "MARTS", Name: "CHUNKS_MV"}
	embedded := &snowflake.ChunkResult{ChunkID: "guide.pdf#4", ChunkText: "embedded"}
	neverEmbedded := &snowflake.ChunkResult{ChunkID: "guide.pdf#7", ChunkText: "refused by the model"}

	tests := []struct {
		name      string
		lookup    *fakeChunkLookup
		chunks    *snowflake.Table
		want      *snowflake.ChunkResult
		wantAsked []string
		wantErr   string
	}{
		{
			name:      "an embedded chunk is found without asking the chunks view",
			lookup:    &fakeChunkLookup{embeddingsChunk: embedded},
			chunks:    chunksTable,
			want:      embedded,
			wantAsked: []string{"embeddings"},
		},
		{
			name:      "a chunk never embedded is found in the chunks view",
			lookup:    &fakeChunkLookup{chunksChunk: neverEmbedded},
			chunks:    chunksTable,
			want:      neverEmbedded,
			wantAsked: []string{"embeddings", "chunks"},
		},
		{
			name:      "without a chunks view a missing chunk is nil",
			lookup:    &fakeChunkLookup{},
			wantAsked: []string{"embeddings"},
		},
		{
			name:      "a chunk in neither view is nil",
			lookup:    &fakeChunkLookup{},
			chunks:    chunksTable,
			wantAsked: []string{"embeddings", "chunks"},
		},
		{
			name:      "an embeddings lookup failure is not treated as absence",
			lookup:    &fakeChunkLookup{embeddingsErr: errors.New("warehouse suspended"), chunksChunk: neverEmbedded},
			chunks:    chunksTable,
			wantAsked: []string{"embeddings"},
			wantErr:   "looking up chunk in the embeddings view: warehouse suspended",
		},
		{
			name:      "a chunks lookup failure is reported",
			lookup:    &fakeChunkLookup{chunksErr: errors.New("not authorized")},
			chunks:    chunksTable,
			wantAsked: []string{"embeddings", "chunks"},
			wantErr:   "looking up chunk in the chunks view: not authorized",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := findCitationChunk(context.Background(), tt.lookup, embeddingsTable, tt.chunks, "guide.pdf#7")
			assert.Equal(t, tt.wantAsked, tt.lookup.asked)
			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestSpokenCue(t *testing.T) {
	cue, ok := spokenCue(&snowflake.ChunkResult{
		ChunkText: "heading\n[1.220-2.980] «Speaker 1» Yeah, who are gonna meet up?",
	})
	require.True(t, ok)
	assert.Equal(t, "Speaker 1", cue.Voice)
	assert.Equal(t, "Yeah, who are gonna meet up?", cue.Text)
	assert.InDelta(t, 1.220, cue.Start, 0.0001)
	assert.InDelta(t, 2.980, cue.End, 0.0001)

	_, ok = spokenCue(&snowflake.ChunkResult{RawText: "a spreadsheet cell"})
	assert.False(t, ok)
	_, ok = spokenCue(nil)
	assert.False(t, ok)

	document := &snowflake.ChunkResult{RawText: "[1.000-2.000] example syntax"}
	_, ok = spokenCueFor("pipelines/audio/stages/convert/notes.pdf.json#0", document)
	assert.False(t, ok, "a document that happens to contain the brackets is not speech")
	cue, ok = spokenCueFor("pipelines/audio/stages/convert/meeting.wav.json#0", document)
	require.True(t, ok)
	assert.Equal(t, "example syntax", cue.Text)
	assert.Empty(t, cue.Voice)
}

func TestStageOf(t *testing.T) {
	assert.Equal(t, "convert", stageOf("pipelines/audio/stages/convert/meeting.wav.json"))
	assert.Equal(t, "crawl", stageOf("pipelines/audio/stages/crawl/meeting.wav"))
	assert.Equal(t, "convert", stageOf("pipelines/audio-stages/stages/convert/meeting.wav.json"))
	assert.Equal(t, "convert", stageOf("pipelines/stages/stages/convert/meeting.wav.json"))
	assert.Empty(t, stageOf("meeting.wav"))
	assert.Empty(t, stageOf("pipelines/audio/stages"))
}
