package unstructured

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"maps"
	"path"
	"path/filepath"
	"slices"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/filestore"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

type Destination interface {
	SyncFilesToDestination(ctx context.Context, store FileRetriever, files []filestore.StoredFile) error
}

// FileRetriever reads a file's contents from the filestore.
type FileRetriever interface {
	Retrieve(ctx context.Context, filePath string) ([]byte, error)
}

// maxReportedFailures and maxReportedFailureBytes bound the returned error,
// which ends up in a condition message the API server caps at 32768 characters.
const (
	maxReportedFailures     = 10
	maxReportedFailureBytes = 8 << 10
)

// S3Destination syncs files to an S3 bucket at prefix/stages/<stageName>/.
type S3Destination struct {
	S3Client  *s3.Client
	Bucket    string
	Prefix    string
	StageName string
	// ConcurrentFiles is the most files synced at once; below 1 means one.
	ConcurrentFiles int
}

// s3Key returns the destination key, preserving the path structure
// relative to the stage directory.
// e.g. "pipelines/p/stages/crawl/permissions/1ABC.json"
//
//	→ "<prefix>/stages/crawl/permissions/1ABC.json"
func (d *S3Destination) s3Key(filePath string) string {
	key := DestinationKey(filePath, d.StageName)
	if key == "" {
		key = path.Join("stages", d.StageName, filePath)
	}
	return path.Join(d.Prefix, key)
}

// SyncFilesToDestination makes the destination stage directory match files.
// A file that fails does not stop the others or the deletion of objects no
// longer upstream; the returned error names the files that failed. Once ctx is
// done it starts no more files, deletes nothing and returns ctx.Err() wrapped.
func (d *S3Destination) SyncFilesToDestination(ctx context.Context, store FileRetriever,
	files []filestore.StoredFile) error {
	logger := log.FromContext(ctx)
	destPrefix := filepath.Join(d.Prefix, "stages", d.StageName) + "/"
	if filepath.Separator != '/' {
		destPrefix = filepath.ToSlash(destPrefix)
	}

	destinationETags, err := d.listDestination(ctx, destPrefix)
	if err != nil {
		return err
	}

	var changedFilePaths []string
	for _, file := range files {
		key := d.s3Key(file.Path)
		destinationETag, exists := destinationETags[key]
		// Whatever is left in destinationETags afterwards is deleted.
		delete(destinationETags, key)
		// Both sides are written by single-part PutObject, so without SSE-KMS the
		// ETag is the content MD5. SSE-KMS ETags never match and take the slow path.
		if exists && file.ETag != "" && file.ETag == destinationETag {
			continue
		}
		changedFilePaths = append(changedFilePaths, file.Path)
	}
	logger.Info("syncing data to S3 destination", "bucket", d.Bucket, "prefix", destPrefix,
		"files", len(files), "unchangedByETag", len(files)-len(changedFilePaths))

	failures := syncAll(ctx, d.ConcurrentFiles, changedFilePaths, func(filePath string) error {
		return d.syncFile(ctx, store, filePath)
	})
	if err := ctx.Err(); err != nil {
		return errors.Join(fmt.Errorf("syncing to s3://%s/%s stopped: %w", d.Bucket, destPrefix, err),
			joinFailures(failures))
	}

	for key := range destinationETags {
		logger.Info("found file in destination no longer in ingestion, deleting", "key", key)
		if _, err := d.S3Client.DeleteObject(ctx, &s3.DeleteObjectInput{
			Bucket: aws.String(d.Bucket),
			Key:    aws.String(key),
		}); err != nil {
			failures[key] = fmt.Errorf("delete object s3://%s/%s: %w", d.Bucket, key, err)
		}
	}

	return joinFailures(failures)
}

// listDestination returns the ETag of every object under destPrefix, keyed by object key.
func (d *S3Destination) listDestination(ctx context.Context, destPrefix string) (map[string]string, error) {
	destinationETags := make(map[string]string)
	paginator := s3.NewListObjectsV2Paginator(d.S3Client, &s3.ListObjectsV2Input{
		Bucket: aws.String(d.Bucket),
		Prefix: aws.String(destPrefix),
	})
	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("list objects s3://%s prefix %q: %w", d.Bucket, destPrefix, err)
		}
		for _, obj := range page.Contents {
			if obj.Key != nil {
				destinationETags[*obj.Key] = aws.ToString(obj.ETag)
			}
		}
	}
	return destinationETags, nil
}

// syncFile uploads filePath unless the destination already holds the same
// SHA-256 checksum for it.
func (d *S3Destination) syncFile(ctx context.Context, store FileRetriever, filePath string) error {
	logger := log.FromContext(ctx)
	data, err := store.Retrieve(ctx, filePath)
	if err != nil {
		return fmt.Errorf("retrieve %s: %w", filePath, err)
	}

	key := d.s3Key(filePath)
	hash := sha256.Sum256(data)
	localSHA256 := base64.StdEncoding.EncodeToString(hash[:])

	headResp, err := d.S3Client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket:       aws.String(d.Bucket),
		Key:          aws.String(key),
		ChecksumMode: types.ChecksumModeEnabled,
	})
	if err != nil {
		var notFoundErr *types.NotFound
		if errors.As(err, &notFoundErr) && notFoundErr.ErrorCode() != "NotFound" {
			return fmt.Errorf("head object s3://%s/%s: %w", d.Bucket, key, err)
		}
		// Any other failure to read the checksum just means uploading.
	} else if headResp.ChecksumSHA256 != nil && *headResp.ChecksumSHA256 == localSHA256 {
		logger.Info("file unchanged, skipping upload", "file", filePath, "key", key)
		return nil
	}

	if _, err := d.S3Client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:            aws.String(d.Bucket),
		Key:               aws.String(key),
		Body:              bytes.NewReader(data),
		ChecksumAlgorithm: types.ChecksumAlgorithmSha256,
	}); err != nil {
		return fmt.Errorf("put object s3://%s/%s: %w", d.Bucket, key, err)
	}
	logger.Info("uploaded file to S3 destination", "key", key)
	return nil
}

// syncAll calls syncOne for every file path, at most limit at once (one when
// limit is below 1), and returns each failure keyed by file path. Once ctx is
// done it starts no more and waits for those already running.
// Not errgroup: one file failing must not stop the rest, so there is no first error to return.
func syncAll(
	ctx context.Context, limit int, filePaths []string, syncOne func(filePath string) error,
) map[string]error {
	var mu sync.Mutex
	failures := map[string]error{}

	slots := make(chan struct{}, max(limit, 1))
	var workers sync.WaitGroup
	for _, filePath := range filePaths {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
		}
		// select picks either case when both are ready, so check before starting.
		if ctx.Err() != nil {
			break
		}
		workers.Go(func() {
			defer func() { <-slots }()
			if err := syncOne(filePath); err != nil {
				mu.Lock()
				defer mu.Unlock()
				failures[filePath] = err
			}
		})
	}
	workers.Wait()
	return failures
}

// joinFailures joins the failures in key order, naming at least one and then
// as many as fit maxReportedFailures and maxReportedFailureBytes, and counting
// the rest. It returns nil for none.
func joinFailures(failures map[string]error) error {
	if len(failures) == 0 {
		return nil
	}
	failedPaths := slices.Sorted(maps.Keys(failures))
	reported := make([]error, 0, maxReportedFailures+1)
	reportedBytes := 0
	for _, failedPath := range failedPaths {
		failure := failures[failedPath]
		// One more byte for the newline errors.Join puts between them.
		failureBytes := len(failure.Error()) + 1
		if len(reported) == maxReportedFailures ||
			(len(reported) > 0 && reportedBytes+failureBytes > maxReportedFailureBytes) {
			break
		}
		reported = append(reported, failure)
		reportedBytes += failureBytes
	}
	if unreported := len(failedPaths) - len(reported); unreported > 0 {
		reported = append(reported, fmt.Errorf("and %d more not shown", unreported))
	}
	return fmt.Errorf("failed to sync %d file(s): %w", len(failedPaths), errors.Join(reported...))
}
