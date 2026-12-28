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
	"fmt"
	"io"
	"log/slog"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/auth"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/awsclienthandler"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/docling"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/k8sclient"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/logger"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/snowflake"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/unstructured"
)

type getCitationImageArgs struct {
	PipelineName string `json:"pipeline_name" jsonschema:"Name of the UnstructuredDataPipeline the chunk came from. Use the same value passed to search_chunks or get_chunks_for_embeddings."`
	ChunkID      string `json:"chunk_id" jsonschema:"The chunk_id of a chunk returned by search_chunks or get_chunks_for_embeddings."`
	// Mode selects the shape of the response. Defaults to modeHighlight when
	// omitted, so a caller that does not care gets the chunk in context.
	Mode string `json:"mode,omitempty" jsonschema:"One of \"highlight\" or \"crop\". \"highlight\" (the default) returns one full page image per cited page, with every cited region on it marked in yellow inside a dotted black outline, so the reader sees the chunk in context. \"crop\" returns one cropped image per cited region of the chunk, with no surrounding page."`
}

// The two shapes get_citation_image can return.
const (
	modeHighlight = "highlight"
	modeCrop      = "crop"
)

// citationMode normalises the mode argument. Omitted means modeHighlight;
// anything unrecognised is refused rather than guessed at, so a caller that
// misspells "crop" is told instead of being handed full pages.
func citationMode(mode string) (string, error) {
	switch normalised := strings.ToLower(strings.TrimSpace(mode)); normalised {
	case "":
		return modeHighlight, nil
	case modeHighlight, modeCrop:
		return normalised, nil
	default:
		return "", fmt.Errorf("mode %q is not %q or %q", mode, modeHighlight, modeCrop)
	}
}

// maxCitationPages bounds how many images one call returns. A chunk spans a
// handful of pages at most, so a larger number means the regions are wrong.
const maxCitationPages = 10

// maxPageImageBytes bounds one page read. The server runs on 512Mi and
// decoding costs several times the encoded size, so an unexpectedly large
// object at that key has to be refused rather than read.
const maxPageImageBytes = 32 << 20

// errCitationNotFound is returned for a chunk that does not exist and for one
// the caller may not read, which must be indistinguishable: telling them
// apart would make the tool an existence oracle over other tenants' data.
const errCitationNotFound = "Error: no chunk with that chunk_id is available in this pipeline."

// destinationClientTTL is how long a built client is reused. The credentials
// inside it are static, so without an expiry a rotated secret would break
// every citation until the pod restarts.
const destinationClientTTL = 5 * time.Minute

// destinationClients hands out an S3 client per pipeline, built from that
// pipeline's own credentials.
//
// Cached because the alternative is reading a Secret and handshaking TLS on
// every citation. Keyed by pipeline so a path handling mistake cannot reach
// another product's bucket.
type destinationClients struct {
	k8sClient *k8sclient.Client

	mu      sync.Mutex
	clients map[string]*destinationClient
}

type destinationClient struct {
	s3Client *s3.Client
	bucket   string
	prefix   string
	builtAt  time.Time
}

func newDestinationClients(k8sClient *k8sclient.Client) *destinationClients {
	return &destinationClients{k8sClient: k8sClient, clients: map[string]*destinationClient{}}
}

func (d *destinationClients) get(ctx context.Context, pipelineName string) (*destinationClient, error) {
	if cached := d.cached(pipelineName); cached != nil {
		return cached, nil
	}

	// Built outside the lock: it reads a pipeline and a Secret from the API
	// server, and holding a process-wide lock across that would make one slow
	// pipeline stall every other pipeline's citations. A lost race just
	// rebuilds a client.
	destination, err := d.k8sClient.GetPipelineDestination(ctx, pipelineName)
	if err != nil {
		return nil, err
	}
	s3Client, err := awsclienthandler.NewS3Client(ctx, destination.AWS)
	if err != nil {
		return nil, fmt.Errorf("creating destination client for pipeline %q: %w", pipelineName, err)
	}

	client := &destinationClient{
		s3Client: s3Client,
		bucket:   destination.Bucket,
		prefix:   destination.Prefix,
		builtAt:  time.Now(),
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	d.clients[pipelineName] = client
	return client, nil
}

func (d *destinationClients) cached(pipelineName string) *destinationClient {
	d.mu.Lock()
	defer d.mu.Unlock()

	cached, ok := d.clients[pipelineName]
	if !ok || time.Since(cached.builtAt) > destinationClientTTL {
		return nil
	}
	return cached
}

// errPageImageMissing reports a key that is not in the destination, which is
// an ordinary outcome rather than a failure: the syncer only uploads the
// stages a pipeline asked it to.
var errPageImageMissing = errors.New("page image is not in the destination")

// fetch reads one object, named relative to the destination prefix. The key
// comes out of a warehouse column, so a key that escapes the prefix or an
// object larger than maxPageImageBytes is refused rather than read.
func (d *destinationClient) fetch(ctx context.Context, key string) ([]byte, error) {
	// path.Join resolves ".." rather than refusing it, which would walk out
	// of this pipeline's prefix and into another product's data in the same
	// bucket, so the key is checked before it is joined.
	// "." and ".." also bypass the prefix guard: path.Clean returns them unchanged
	// and strings.HasPrefix(key, "../") misses ".." (no trailing slash).
	if key == "" || key == "." || key == ".." || path.IsAbs(key) || key != path.Clean(key) || strings.HasPrefix(key, "../") {
		return nil, fmt.Errorf("page image key %q is not a plain relative path", key)
	}
	fullKey := path.Join(d.prefix, key)

	object, err := awsclienthandler.GetObject(ctx, d.s3Client, d.bucket, fullKey)
	if err != nil {
		var noSuchKey *s3types.NoSuchKey
		var notFound *s3types.NotFound
		if errors.As(err, &noSuchKey) || errors.As(err, &notFound) {
			return nil, fmt.Errorf("%w: %s", errPageImageMissing, fullKey)
		}
		return nil, fmt.Errorf("reading %s: %w", fullKey, err)
	}
	defer object.Body.Close() //nolint:errcheck // read-only body

	data, err := io.ReadAll(io.LimitReader(object.Body, maxPageImageBytes+1))
	if err != nil {
		return nil, fmt.Errorf("reading %s: %w", fullKey, err)
	}
	if len(data) > maxPageImageBytes {
		return nil, fmt.Errorf("page image %s is larger than %d bytes", fullKey, maxPageImageBytes)
	}
	return data, nil
}

func RegisterGetCitationImage(s *mcp.Server, k8sClient *k8sclient.Client) {
	destinations := newDestinationClients(k8sClient)

	mcp.AddTool(s, &mcp.Tool{
		Name: "get_citation_image",
		Description: `Return an image showing where in the source page a chunk was taken from.

Always set mode explicitly, to either "highlight" or "crop". These are two views of the same citation, not two different pieces of evidence, so pick the one that answers the question and call this tool ONCE per chunk. Do NOT call it again for the same chunk with the other mode: it returns the same region a second time and tells you nothing new.
  - "highlight" (the default if you omit mode) returns the full page with each cited region marked in yellow inside a dotted black outline. Use it to show the reader where on the page an answer came from. One image per page the chunk covers, so a chunk spanning a page break returns two.
  - "crop" returns only the cited regions, cut out with no surrounding page. Use it when the reader only needs the cited text itself. One image per region, so a chunk covering several blocks on one page returns several.

Use this after search_chunks or get_chunks_for_embeddings has given you a chunk_id.
Not every chunk has a page image. A recording returns the spoken line, its start and end, and a link to the audio. A spreadsheet or a web page has text and no picture, and the tool says so rather than failing.
On error: report the exact error to the user and STOP. Do NOT retry with other pipelines or other chunk ids.`,
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args getCitationImageArgs) (*mcp.CallToolResult, any, error) {
		username := ""
		if tokenInfo, ok := auth.TokenInfoFromContext(ctx); ok {
			username = tokenInfo.Username
		}
		ctx = logger.NewContext(ctx, uuid.NewString(), "get_citation_image", username)
		log := logger.FromContext(ctx)

		log.Info("tool invoked", "pipeline_name", args.PipelineName, "chunk_id", args.ChunkID, "mode", args.Mode)

		if args.PipelineName == "" || args.ChunkID == "" {
			return toolError(log, "missing required parameters", nil,
				"Error: pipeline_name and chunk_id are required. Call search_chunks first."), nil, nil
		}

		mode, modeErr := citationMode(args.Mode)
		if modeErr != nil {
			return toolError(log, "unrecognised mode", modeErr,
				fmt.Sprintf("Error: mode must be %q or %q.", modeHighlight, modeCrop)), nil, nil
		}

		// Validated rather than split: it is caller supplied, and it is bound
		// into a query against another tenant's warehouse.
		_, parseErr := unstructured.ParseChunkID(args.ChunkID)
		if parseErr != nil {
			return toolError(log, "malformed chunk id", parseErr,
				fmt.Sprintf("Error: %q is not a valid chunk_id.", args.ChunkID)), nil, nil
		}

		if !isPipelineAllowed(ctx, args.PipelineName) {
			return toolError(log, "pipeline not in per-client allow-list", nil,
				fmt.Sprintf("Error: pipeline %q is not accessible in this session.", args.PipelineName)), nil, nil
		}

		oauthToken, ok := auth.AccessTokenFromContext(ctx)
		if !ok {
			return toolError(log, "oauth token not found in context", nil, errOAuthTokenNotFound), nil, nil
		}

		if k8sClient == nil {
			return toolError(log, "kubernetes client is nil", nil,
				"Error: kubernetes client is not initialized"), nil, nil
		}

		// Messages from here on name nothing the caller did not supply, since
		// the model is told to repeat them to a user. They do still say which
		// step failed: the allow-list above already decided this caller may
		// ask about this pipeline, so a configuration fault is theirs to see.
		// Only the chunk itself is hidden, below.
		configs, err := k8sClient.GetPipelineSearchQueryConfigs(ctx, args.PipelineName)
		if err != nil {
			return toolError(log, "failed to get pipeline query config", err,
				resolveErrorMessage(err, args.PipelineName)), nil, nil
		}
		embeddingsTable, err := snowflakeTable(&configs.Embeddings)
		if err != nil {
			return toolError(log, "pipeline query config has empty fields", err,
				fmt.Sprintf("Error: pipeline %q has incomplete Snowflake query configuration",
					args.PipelineName)), nil, nil
		}
		var chunksTable *snowflake.Table
		if configs.Chunks != nil {
			table, tableErr := snowflakeTable(configs.Chunks)
			if tableErr != nil {
				return toolError(log, "pipeline chunks query config has empty fields", tableErr,
					fmt.Sprintf("Error: pipeline %q has incomplete Snowflake query configuration",
						args.PipelineName)), nil, nil
			}
			chunksTable = &table
		}

		// The authorization check. Runs as the caller, so a chunk their row
		// access policy hides simply is not there.
		chunk, err := findCitationChunk(ctx, snowflakeChunkLookup{oauthToken: oauthToken},
			embeddingsTable, chunksTable, args.ChunkID)
		if err != nil {
			// A failed query is not an absent chunk. Reporting it as one would
			// have the model stop and tell the user their citation does not
			// exist, when the warehouse was briefly unreachable.
			return toolError(log, "failed to look up chunk", err,
				fmt.Sprintf("Error: the lookup for chunk %q failed. This is not the same as the chunk being absent, so it is worth retrying.",
					args.ChunkID)), nil, nil
		}
		if chunk == nil {
			return toolError(log, "chunk not visible to caller", nil, errCitationNotFound), nil, nil
		}

		regions, regionErr := decodeRegions(chunk.Regions)
		if regionErr != nil {
			return toolError(log, "chunk regions could not be read", regionErr,
				"Error: this chunk's page regions are unreadable."), nil, nil
		}

		pages, dropped := citedPages(regions)
		if len(pages) == 0 {
			if cue, ok := spokenCueFor(args.ChunkID, chunk); ok {
				return audioCitation(ctx, log, destinations, args.PipelineName, args.ChunkID, cue), nil, nil
			}
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{
				Text: fmt.Sprintf("No page image is available for chunk %q. Its source format has no pages to render, or it was processed before page images were stored.", args.ChunkID),
			}}}, nil, nil
		}

		destination, err := destinations.get(ctx, args.PipelineName)
		if err != nil {
			return toolError(log, "failed to resolve destination", err,
				fmt.Sprintf("Error: unable to resolve the destination for pipeline %q.",
					args.PipelineName)), nil, nil
		}

		summary := fmt.Sprintf("Citation for chunk %q from %s, %d page(s): %s",
			args.ChunkID, chunk.FileID, len(pages), pageList(pages))
		if dropped > 0 {
			summary += fmt.Sprintf(" (%d further page(s) omitted, which means this chunk's regions are wrong)",
				dropped)
		}
		var images []mcp.Content
		var missing []int

		var failure *mcp.CallToolResult
		if mode == modeHighlight {
			images, missing, failure = highlightedPages(ctx, log, destination, regions, pages)
		} else {
			images, missing, failure = croppedRegions(ctx, log, destination, regions, pages)
		}
		if failure != nil {
			return failure, nil, nil
		}

		if len(images) == 0 {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{
				Text: fmt.Sprintf("No page image is available for chunk %q. It was not found in this pipeline's destination.", args.ChunkID),
			}}}, nil, nil
		}
		if len(missing) > 0 {
			summary += fmt.Sprintf(" (page(s) %s are cited but not in the destination)", pageNumbers(missing))
		}
		content := append([]mcp.Content{&mcp.TextContent{Text: summary}}, images...)

		log.Info("completed successfully", "pipeline", args.PipelineName,
			"chunk_id", args.ChunkID, "images", len(images), "missing", len(missing),
			"mode", mode)
		return &mcp.CallToolResult{
			// Lets a client tell these images from those other MCP servers return.
			Meta:    mcp.Meta{"unstructured.dataverse.redhat.com/type": "citation"},
			Content: content,
		}, nil, nil
	})
}

// highlightedPages renders one full page per cited page, each with its regions
// highlighted. It returns the images, the pages absent from the destination,
// and a non-nil result the tool should return as-is when a page fails for any
// other reason.
func highlightedPages(ctx context.Context, log *slog.Logger, destination *destinationClient,
	regions []docling.Region, pages []citedPage) ([]mcp.Content, []int, *mcp.CallToolResult) {
	var images []mcp.Content
	var missing []int

	for _, page := range pages {
		pageBytes, pageErr := highlightPage(ctx, destination, regions, page)
		// A page whose regions all collapse to no pixels is skipped for the
		// same reason a missing one is: the chunk's other pages still are
		// worth showing.
		if errors.Is(pageErr, errPageImageMissing) ||
			errors.Is(pageErr, unstructured.ErrNoRegionsOnPage) {
			log.Info("no citation image for page", "page", page.pageNo, "error", pageErr)
			missing = append(missing, page.pageNo)
			continue
		}
		if pageErr != nil {
			return nil, nil, toolError(log, "failed to produce citation image", pageErr,
				fmt.Sprintf("Error: unable to read the page image for page %d.", page.pageNo))
		}
		images = append(images, &mcp.ImageContent{Data: pageBytes, MIMEType: "image/png"})
	}
	return images, missing, nil
}

// croppedRegions cuts one image per cited region. Regions are matched to
// pages by number, so the maxCitationPages cap that built pages bounds this
// path too and the cache key identifies the bytes it holds. Page images are
// cached so the same page is not fetched again for every region on it.
// Returns are as for highlightedPages.
func croppedRegions(ctx context.Context, log *slog.Logger, destination *destinationClient,
	regions []docling.Region, pages []citedPage) ([]mcp.Content, []int, *mcp.CallToolResult) {
	var images []mcp.Content
	var missing []int
	pageKeys := make(map[int]string, len(pages))
	for _, page := range pages {
		pageKeys[page.pageNo] = page.image
	}
	pageCache := map[int][]byte{}
	missingPages := map[int]bool{}

	for _, region := range regions {
		key, cited := pageKeys[region.PageNo]
		if !cited || missingPages[region.PageNo] {
			continue
		}
		pageImage, cached := pageCache[region.PageNo]
		if !cached {
			var fetchErr error
			pageImage, fetchErr = destination.fetch(ctx, key)
			if errors.Is(fetchErr, errPageImageMissing) {
				log.Info("page image is not in the destination", "page", region.PageNo, "error", fetchErr)
				missingPages[region.PageNo] = true
				missing = append(missing, region.PageNo)
				continue
			}
			if fetchErr != nil {
				return nil, nil, toolError(log, "failed to fetch page image", fetchErr,
					fmt.Sprintf("Error: unable to read the page image for page %d.", region.PageNo))
			}
			pageCache[region.PageNo] = pageImage
		}
		cropped, cropErr := unstructured.CropRegion(pageImage, region.BBox)
		if cropErr != nil {
			// Skipped rather than fatal, because the other regions of this
			// chunk are still worth showing. A box that rounds to no pixels
			// is the ordinary cause.
			log.Info("region could not be cropped", "page", region.PageNo, "error", cropErr)
			continue
		}
		images = append(images, &mcp.ImageContent{Data: cropped, MIMEType: "image/png"})
	}
	return images, missing, nil
}

// highlightPage fetches one page's full image and highlights the cited regions
// on it.
func highlightPage(ctx context.Context, destination *destinationClient,
	regions []docling.Region, page citedPage) ([]byte, error) {
	pageImage, err := destination.fetch(ctx, page.image)
	if err != nil {
		return nil, err
	}
	return unstructured.HighlightCitation(ctx, pageImage, regions, page.pageNo)
}

// citedPage is one page of a chunk and where its image lives.
type citedPage struct {
	pageNo int
	image  string
}

// citedPages returns the distinct pages a chunk covers that have an image, in
// page order, capped at maxCitationPages, and how many the cap dropped. A
// region with no image is skipped: most input formats render no pages, and
// the writer leaves the field empty for those.
func citedPages(regions []docling.Region) (pages []citedPage, dropped int) {
	seen := map[int]string{}
	for _, region := range regions {
		if region.Image == "" {
			continue
		}
		if _, ok := seen[region.PageNo]; !ok {
			seen[region.PageNo] = region.Image
		}
	}

	pages = make([]citedPage, 0, len(seen))
	for pageNo, image := range seen {
		pages = append(pages, citedPage{pageNo: pageNo, image: image})
	}
	sort.Slice(pages, func(i, j int) bool { return pages[i].pageNo < pages[j].pageNo })

	if len(pages) > maxCitationPages {
		dropped = len(pages) - maxCitationPages
		pages = pages[:maxCitationPages]
	}
	return pages, dropped
}

// decodeRegions reads the regions column, which is absent for a chunk
// written before citations existed.
func decodeRegions(raw json.RawMessage) ([]docling.Region, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var regions []docling.Region
	if err := json.Unmarshal(raw, &regions); err != nil {
		return nil, fmt.Errorf("decoding regions: %w", err)
	}
	return regions, nil
}

func pageNumbers(pages []int) string {
	numbers := make([]string, len(pages))
	for i, pageNo := range pages {
		numbers[i] = fmt.Sprintf("%d", pageNo)
	}
	return strings.Join(numbers, ", ")
}

func pageList(pages []citedPage) string {
	numbers := make([]string, len(pages))
	for i, page := range pages {
		numbers[i] = fmt.Sprintf("%d", page.pageNo)
	}
	return strings.Join(numbers, ", ")
}

// chunkLookup finds one chunk by ID as the caller; an interface so the order
// of lookups can be tested without a warehouse.
type chunkLookup interface {
	inEmbeddings(ctx context.Context, table snowflake.Table, chunkID string) (*snowflake.ChunkResult, error)
	inChunks(ctx context.Context, table snowflake.Table, chunkID string) (*snowflake.ChunkResult, error)
}

type snowflakeChunkLookup struct {
	oauthToken string
}

func (l snowflakeChunkLookup) inEmbeddings(
	ctx context.Context, table snowflake.Table, chunkID string,
) (*snowflake.ChunkResult, error) {
	return snowflake.GetChunkByID(ctx, l.oauthToken, table.Database, table.Schema, table.Name, chunkID)
}

func (l snowflakeChunkLookup) inChunks(
	ctx context.Context, table snowflake.Table, chunkID string,
) (*snowflake.ChunkResult, error) {
	return snowflake.GetChunkByIDInChunksView(ctx, l.oauthToken, table.Database, table.Schema, table.Name, chunkID)
}

// spokenCue reads the timed line stamped into the chunk. The time and speaker
// live in that text, so citation does not need a new warehouse column.
// spokenCueFor is a timed line from a recording. A document whose text
// happens to contain the same brackets is left on the page-image path.
func spokenCueFor(chunkID string, chunk *snowflake.ChunkResult) (docling.Cue, bool) {
	if !recordingChunk(chunkID) {
		return docling.Cue{}, false
	}
	return spokenCue(chunk)
}

// recordingChunk reports whether the converted file named by chunkID came
// from an audio file. The converted object is the raw path plus ".json".
func recordingChunk(chunkID string) bool {
	parsed, err := unstructured.ParseChunkID(chunkID)
	if err != nil {
		return false
	}
	return docling.IsAudio(strings.TrimSuffix(parsed.FilePath, ".json"))
}

func spokenCue(chunk *snowflake.ChunkResult) (docling.Cue, bool) {
	if chunk == nil {
		return docling.Cue{}, false
	}
	for _, line := range []string{chunk.RawText, chunk.ChunkText} {
		for _, part := range strings.Split(line, "\n") {
			if cue, ok := docling.ParseCue(part); ok {
				return cue, true
			}
		}
	}
	return docling.Cue{}, false
}

func audioCitation(
	ctx context.Context, log *slog.Logger, destinations *destinationClients,
	pipelineName, chunkID string, cue docling.Cue,
) *mcp.CallToolResult {
	text := cue.Text
	if cue.Voice != "" {
		text = cue.Voice + ": " + cue.Text
	}
	body := fmt.Sprintf("%s\n%.3fs-%.3fs", text, cue.Start, cue.End)
	if audio, ok := recordingURL(ctx, destinations, pipelineName, chunkID); ok {
		body += "\n" + audio
	} else {
		log.Info("citation has no audio object", "chunk_id", chunkID)
	}
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: body}}}
}

// recordingURL presigns the raw recording named by the converted JSON.
// The chunk id is the converted object. The audio link exists once destination
// sync has copied both that JSON and the crawl object it points at.
func recordingURL(ctx context.Context, destinations *destinationClients, pipelineName, chunkID string) (string, bool) {
	parsed, err := unstructured.ParseChunkID(chunkID)
	if err != nil {
		return "", false
	}
	stage := stageOf(parsed.FilePath)
	if stage == "" {
		return "", false
	}
	destination, err := destinations.get(ctx, pipelineName)
	if err != nil {
		return "", false
	}
	key := unstructured.DestinationKey(parsed.FilePath, stage)
	if key == "" {
		return "", false
	}
	body, err := destination.fetch(ctx, key)
	if err != nil {
		return "", false
	}
	var stored unstructured.ConvertedFile
	if err := json.Unmarshal(body, &stored); err != nil || stored.Validate() != nil {
		return "", false
	}
	rawPath := stored.ConvertedDocument.Metadata.RawFilePath
	rawStage := stageOf(rawPath)
	if rawPath == "" || rawStage == "" {
		return "", false
	}
	// A signed URL does not mean the object was synced. A missing recording
	// stays a text citation instead of a link that 404s.
	exists, err := destination.objectExists(ctx, rawPath, rawStage)
	if err != nil || !exists {
		return "", false
	}
	audio, err := destination.presignStoredFile(ctx, rawPath, rawStage)
	if err != nil {
		return "", false
	}
	return audio, true
}

// stageOf returns the stage directory in a pipeline object key. Keys look
// like pipelines/<pipeline>/stages/<stage>/<file>, and the stage selects
// which destination bucket holds the object.
func stageOf(filePath string) string {
	// pipelines/<name>/stages/<stage>/<file>. The name itself may be
	// "stages" or end in "stages", so the first substring is not the marker.
	parts := strings.Split(filePath, "/")
	for i := 0; i+4 < len(parts); i++ {
		if parts[i] == "pipelines" && parts[i+2] == "stages" && parts[i+3] != "" {
			return parts[i+3]
		}
	}
	return ""
}

// findCitationChunk looks a chunk up in the embeddings view, then in the chunks
// view when there is one. Keyword search returns chunks the embedding model
// refused or has not reached yet, and only the chunks view holds those. Returns
// nil when neither has a row the caller can see.
func findCitationChunk(
	ctx context.Context, lookup chunkLookup, embeddings snowflake.Table, chunks *snowflake.Table, chunkID string,
) (*snowflake.ChunkResult, error) {
	chunk, err := lookup.inEmbeddings(ctx, embeddings, chunkID)
	if err != nil {
		return nil, fmt.Errorf("looking up chunk in the embeddings view: %w", err)
	}
	if chunk != nil || chunks == nil {
		return chunk, nil
	}
	chunk, err = lookup.inChunks(ctx, *chunks, chunkID)
	if err != nil {
		return nil, fmt.Errorf("looking up chunk in the chunks view: %w", err)
	}
	return chunk, nil
}

// toolError logs the failure with its cause and renders the message the
// caller sees, which carries no infrastructure detail: the caller is a model
// that was told to repeat the error verbatim to a user.
func toolError(log *slog.Logger, logMessage string, cause error, userMessage string) *mcp.CallToolResult {
	if cause != nil {
		log.Error(logMessage, "error", cause)
	} else {
		log.Error(logMessage)
	}
	return &mcp.CallToolResult{
		Content: []mcp.Content{&mcp.TextContent{Text: userMessage}},
		IsError: true,
	}
}
