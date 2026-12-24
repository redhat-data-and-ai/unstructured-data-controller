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

package filestore

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/awsclienthandler"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// EnvListFromCache, set to "true", makes ListFilesInPath walk the local cache
// instead of listing S3. It is only correct while the cache holds every object
// under the listed path, so a fresh or shared cache silently misses files.
const EnvListFromCache = "FILESTORE_LIST_FROM_CACHE"

// tempFileName matches the files writeFileAtomic renames into place, which never reach S3.
var tempFileName = regexp.MustCompile(`\.tmp-[0-9]+$`)

type FileStore struct {
	// all files will be stored relative to this root
	root string
	// listFromCache is set from EnvListFromCache.
	listFromCache bool
	// s3 client to connect to S3
	s3Client *s3.Client
	// s3 bucket to store files
	s3Bucket string
	// file locks
	localFileLocks sync.Map
	s3FileLocks    sync.Map
}

// New creates a new FileStore instance, examples:
// rootPath: /var/lib/unstructured/
// s3Bucket: unstructured-data-bucket
func New(_ context.Context, rootPath string, s3Bucket string) (*FileStore, error) {
	if err := os.MkdirAll(rootPath, 0o755); err != nil {
		return nil, fmt.Errorf("failed to create cache directory %s: %w", rootPath, err)
	}

	// generate s3 client
	s3Client, err := awsclienthandler.GetFileStoreS3Client()
	if err != nil {
		return nil, err
	}

	return &FileStore{
		root:          rootPath,
		listFromCache: os.Getenv(EnvListFromCache) == "true",
		s3Client:      s3Client,
		s3Bucket:      s3Bucket,
	}, nil
}

// Store locally and then to S3
func (fs *FileStore) Store(ctx context.Context, path string, data []byte) error {
	logger := log.FromContext(ctx)

	localPath := filepath.Join(fs.root, path)
	s3Path := path

	// acquire both the locks first
	fs.lockFile(localPath, s3Path)
	defer fs.unlockFile(localPath, s3Path)

	// first, we need to recursively create the directories before writing the file
	directoryStructure := filepath.Dir(localPath)
	// if there are no directories to create, then we can skip this step and move on to writing the file
	if directoryStructure != "" {
		if err := os.MkdirAll(directoryStructure, 0755); err != nil {
			return err
		}
	}

	// write to local filesystem
	logger.Info("writing file to local filesystem", "path", localPath)
	err := writeFileAtomic(localPath, data)
	if err != nil {
		return err
	}

	// upload to S3
	logger.Info("uploading file to S3", "path", s3Path)
	_, err = fs.s3Client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(fs.s3Bucket),
		Key:    aws.String(s3Path),
		Body:   bytes.NewReader(data),
	})
	if err != nil {
		// if we are not able to store in s3, then also delete the local file
		logger.Error(err, "failed to store file in S3, deleting local file", "path", localPath)
		if removeErr := os.Remove(localPath); removeErr != nil {
			return removeErr
		}
		return err
	}
	logger.Info("successfully stored file in S3", "path", s3Path)
	return nil
}

// please acquire the lock before calling this function
// this only checks if the file exists and is not a directory
// this function is used to check if the file exists in the local cache
func (fs *FileStore) fileExistsInCache(path string) (bool, error) {
	localPath := filepath.Join(fs.root, path)

	// check if the file exists locally
	info, err := os.Stat(localPath)
	if err != nil {
		if os.IsNotExist(err) {
			// if the file does not exist locally, return false
			return false, nil
		}
		// this is a legit error, return it
		return false, err
	}

	// make sure the path is not a directory
	if info.IsDir() {
		return false, fmt.Errorf("path is a directory: %s", localPath)
	}

	// file exists locally, return true
	return true, nil
}

// make sure to acquire the locks before calling this function
func (fs *FileStore) fileExistsInS3(ctx context.Context, path string) (bool, error) {
	s3Path := path

	s3PathExists, err := awsclienthandler.ObjectExists(ctx, fs.s3Client, fs.s3Bucket, s3Path)
	if err != nil {
		return false, err
	}
	return s3PathExists, nil
}

func (fs *FileStore) Exists(ctx context.Context, path string) (bool, error) {
	localPath := filepath.Join(fs.root, path)
	s3Path := path

	// acquire both the locks first
	fs.lockFile(localPath, s3Path)
	defer fs.unlockFile(localPath, s3Path)

	// check if the file exists locally
	exists, err := fs.fileExistsInCache(path)
	if err != nil {
		return false, err
	}
	if exists {
		return true, nil
	}

	// file does not exist locally, try to retrieve from S3
	return fs.fileExistsInS3(ctx, path)
}

// Try to retrieve from local filesystem first, if not found, try to retrieve from S3
// if the file is found in S3, it will be stored in the local cache as well
func (fs *FileStore) Retrieve(ctx context.Context, path string) ([]byte, error) {
	localPath := filepath.Join(fs.root, path)
	s3Path := path

	// acquire both the locks first
	fs.lockFile(localPath, s3Path)
	defer fs.unlockFile(localPath, s3Path)

	existsInCache, err := fs.fileExistsInCache(path)
	if err != nil {
		return nil, err
	}
	if existsInCache {
		return os.ReadFile(localPath)
	}

	// file does not exist locally, try to retrieve from S3
	existsInS3, err := fs.fileExistsInS3(ctx, path)
	if err != nil {
		return nil, err
	}
	if !existsInS3 {
		return nil, fmt.Errorf("file does not exist: %s", localPath)
	}

	s3Object, err := fs.s3Client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(fs.s3Bucket),
		Key:    aws.String(path),
	})
	if err != nil {
		return nil, err
	}

	data, err := io.ReadAll(s3Object.Body)
	if err != nil {
		return nil, err
	}

	// write to local filesystem
	if err := os.MkdirAll(filepath.Dir(localPath), 0o755); err != nil {
		return nil, err
	}
	if err := writeFileAtomic(localPath, data); err != nil {
		return nil, err
	}

	return data, nil
}

// writeFileAtomic writes data to a temporary file beside path and renames it
// into place. The locks are per FileStore and each reconcile has its own, so
// without this a concurrent reader of the shared cache could see a partial file.
func writeFileAtomic(path string, data []byte) (err error) {
	tmp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	defer func() {
		if err == nil {
			return
		}
		removeErr := os.Remove(tmp.Name()) //nolint:gosec // G703: root confinement deferred, see G304 in .golangci.yml
		if removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			err = errors.Join(err, removeErr)
		}
	}()

	if _, err = tmp.Write(data); err != nil {
		return errors.Join(err, tmp.Close())
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	// CreateTemp makes the file 0600; match what os.WriteFile produced before.
	if err = os.Chmod(tmp.Name(), 0o644); err != nil { //nolint:gosec // G302: deliberate, see above
		return err
	}
	return os.Rename(tmp.Name(), path) //nolint:gosec // G703: root confinement deferred, see G304 in .golangci.yml
}

func (fs *FileStore) GetFileURL(ctx context.Context, path string) (string, error) {
	s3Path := path
	return awsclienthandler.GetPresignedURL(ctx, fs.s3Client, fs.s3Bucket, s3Path)
}

func (fs *FileStore) Delete(ctx context.Context, path string) error {
	localPath := filepath.Join(fs.root, path)
	s3Path := path

	// acquire both the locks first
	fs.lockFile(localPath, s3Path)
	defer fs.unlockFile(localPath, s3Path)

	// delete from local filesystem
	err := os.Remove(localPath)
	// if the file does not exist, ignore it and move on to delete from S3
	if err != nil && !os.IsNotExist(err) {
		return err
	}

	// delete from S3
	_, err = fs.s3Client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(fs.s3Bucket),
		Key:    aws.String(s3Path),
	})
	if err != nil {
		var notFound *s3types.NotFound
		if errors.As(err, &notFound) {
			return fmt.Errorf("file does not exist: %s", localPath)
		}
		return err
	}

	return nil
}

// Note: this function is not thread safe and is prone to race conditions
// as we do not have directory level locks implemented
func (fs *FileStore) ListFilesInPath(ctx context.Context, path string) ([]string, error) {
	if fs.listFromCache {
		return fs.listFilesInCache(path)
	}
	objects, err := awsclienthandler.ListObjectsInPrefix(ctx, fs.s3Client, fs.s3Bucket, path)
	if err != nil {
		return nil, err
	}

	slices.SortStableFunc(objects, func(a, b s3types.Object) int {
		return cmp.Compare(aws.ToInt64(a.Size), aws.ToInt64(b.Size))
	})

	files := []string{}
	for _, object := range objects {
		files = append(files, *object.Key)
	}
	return files, nil
}

// listFilesInCache returns the cached files under path, smallest first like
// ListFilesInPath, or none if path is not cached.
func (fs *FileStore) listFilesInCache(path string) ([]string, error) {
	type cachedFile struct {
		key  string
		size int64
	}
	root := filepath.Join(fs.root, path)
	// S3 lists a missing prefix as empty.
	if _, err := os.Stat(root); errors.Is(err, os.ErrNotExist) {
		return []string{}, nil
	}
	var cachedFiles []cachedFile
	err := filepath.WalkDir(root, func(localPath string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() || tempFileName.MatchString(entry.Name()) {
			return nil
		}
		info, err := entry.Info()
		if errors.Is(err, os.ErrNotExist) {
			return nil // deleted during the walk
		}
		if err != nil {
			return err
		}
		key, err := filepath.Rel(fs.root, localPath)
		if err != nil {
			return err
		}
		cachedFiles = append(cachedFiles, cachedFile{key: filepath.ToSlash(key), size: info.Size()})
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("listing cached files under %s: %w", path, err)
	}

	slices.SortStableFunc(cachedFiles, func(a, b cachedFile) int { return cmp.Compare(a.size, b.size) })
	files := make([]string, 0, len(cachedFiles))
	for _, cached := range cachedFiles {
		files = append(files, cached.key)
	}
	return files, nil
}

func (fs *FileStore) lockLocalFile(path string) {
	// if this is the first time we're locking this file, create a new mutex
	// LoadOrStore will take care of initializing the mutex if not already present
	mutex, _ := fs.localFileLocks.LoadOrStore(path, &sync.Mutex{})
	mutex.(*sync.Mutex).Lock()
}

func (fs *FileStore) unlockLocalFile(path string) {
	// we should not be using LoadOrStore because we expect the mutex to be present
	// but well, just in case
	mutex, _ := fs.localFileLocks.LoadOrStore(path, &sync.Mutex{})
	mutex.(*sync.Mutex).Unlock()
}

func (fs *FileStore) lockS3File(path string) {
	mutex, _ := fs.s3FileLocks.LoadOrStore(path, &sync.Mutex{})
	mutex.(*sync.Mutex).Lock()
}

func (fs *FileStore) unlockS3File(path string) {
	mutex, _ := fs.s3FileLocks.LoadOrStore(path, &sync.Mutex{})
	mutex.(*sync.Mutex).Unlock()
}

func (fs *FileStore) lockFile(localPath, s3Path string) {
	fs.lockLocalFile(localPath)
	fs.lockS3File(s3Path)
}

func (fs *FileStore) unlockFile(localPath, s3Path string) {
	fs.unlockLocalFile(localPath)
	fs.unlockS3File(s3Path)
}
