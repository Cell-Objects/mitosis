package assets

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/protocol"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
)

const (
	warmFiles  = 16
	warmBytes  = 64 << 20
	partSuffix = ".tmp"
)

var warmMemory = semaphore.NewWeighted(warmBytes)

type Source interface {
	Get(ctx context.Context, key string) outcome.Read[[]byte]
}

type Files interface {
	Open(digest string, size uint64) (*os.File, error)
}

type TemporaryError struct{ Err error }

func (e *TemporaryError) Error() string { return e.Err.Error() }
func (e *TemporaryError) Unwrap() error { return e.Err }

type Store struct {
	root     string
	source   Source
	changing sync.Mutex
	mu       sync.Mutex
	checked  map[string]bool
}

var _ Files = (*Store)(nil)

type StoreOptions struct {
	Root   string
	Source Source `required:"where the files are downloaded from"`
}

func NewStore(options StoreOptions) (*Store, error) {
	if err := parts.Check(options); err != nil {
		return nil, err
	}
	if options.Root == "" {
		return nil, errors.New("the static files have no directory")
	}
	return &Store{root: options.Root, source: options.Source, checked: map[string]bool{}}, nil
}

func (s *Store) path(digest string) string { return filepath.Join(s.root, digest[:2], digest) }

func (s *Store) Warm(ctx context.Context, index *protocol.AssetIndex) error {
	s.changing.Lock()
	defer s.changing.Unlock()
	group, running := errgroup.WithContext(ctx)
	group.SetLimit(warmFiles)
	asked := map[string]bool{}
	for name, entry := range index.Entries {
		if asked[entry.Sha256] {
			continue
		}
		asked[entry.Sha256] = true
		group.Go(func() error {
			if running.Err() != nil {
				return &TemporaryError{Err: context.Cause(running)}
			}
			there, err := s.present(entry)
			if err != nil || there {
				return err
			}
			weight := int64(min(entry.Bytes, warmBytes))
			if err := warmMemory.Acquire(running, weight); err != nil {
				return &TemporaryError{Err: err}
			}
			defer warmMemory.Release(weight)
			return s.download(running, name, entry)
		})
	}
	return group.Wait()
}

func (s *Store) present(entry protocol.AssetEntry) (bool, error) {
	if _, ok := protocol.AssetBlobKey(entry.Sha256); !ok {
		return false, fmt.Errorf("invalid asset digest %q", entry.Sha256)
	}
	file, found, err := outcome.Get(outcome.File(os.Open(s.path(entry.Sha256))))
	if err != nil {
		return false, &TemporaryError{Err: fmt.Errorf("examine a static file: %w", err)}
	}
	if !found {
		return false, nil
	}
	defer func() { _ = file.Close() }()
	info, err := file.Stat()
	if err != nil {
		return false, &TemporaryError{Err: fmt.Errorf("examine a static file: %w", err)}
	}
	if !info.Mode().IsRegular() || uint64(info.Size()) != entry.Bytes {
		return false, nil
	}
	if s.isChecked(entry.Sha256) {
		return true, nil
	}
	sum := sha256.New()
	if _, err := io.Copy(sum, file); err != nil {
		return false, &TemporaryError{Err: fmt.Errorf("read a static file: %w", err)}
	}
	if hex.EncodeToString(sum.Sum(nil)) != entry.Sha256 {
		return false, nil
	}
	s.setChecked(entry.Sha256, true)
	return true, nil
}

func (s *Store) isChecked(digest string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.checked[digest]
}

func (s *Store) setChecked(digest string, checked bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if checked {
		s.checked[digest] = true
	} else {
		delete(s.checked, digest)
	}
}

func (s *Store) download(ctx context.Context, name string, entry protocol.AssetEntry) error {
	key, _ := protocol.AssetBlobKey(entry.Sha256)
	body, found, err := outcome.Get(s.source.Get(ctx, key))
	switch {
	case err != nil:
		return &TemporaryError{Err: fmt.Errorf("read asset %s: %w", name, err)}
	case !found:
		return fmt.Errorf("asset %s missing from the bucket at %s", name, key)
	case uint64(len(body)) != entry.Bytes:
		return fmt.Errorf("asset %s has the wrong bucket size", name)
	}
	if actual := digest(body); actual != entry.Sha256 {
		return fmt.Errorf("asset %s checksum mismatch: expected %s, got %s", name, entry.Sha256, actual)
	}
	if err := publish(s.path(entry.Sha256), body); err != nil {
		return &TemporaryError{Err: err}
	}
	s.setChecked(entry.Sha256, true)
	return nil
}

func (s *Store) Open(digest string, size uint64) (*os.File, error) {
	if _, ok := protocol.AssetBlobKey(digest); !ok {
		return nil, fmt.Errorf("invalid asset digest %q", digest)
	}
	file, err := os.Open(s.path(digest))
	if err != nil {
		return nil, fmt.Errorf("open a static file: %w", err)
	}
	info, err := file.Stat()
	if err == nil && uint64(info.Size()) != size {
		err = fmt.Errorf("the static file %s has %d bytes, not %d", digest, info.Size(), size)
	}
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	return file, nil
}

func (s *Store) Sweep(kept ...*protocol.AssetIndex) error {
	s.changing.Lock()
	defer s.changing.Unlock()
	named := map[string]bool{}
	for _, index := range kept {
		for _, entry := range index.Entries {
			named[entry.Sha256] = true
		}
	}
	shards, found, err := outcome.Get(outcome.File(os.ReadDir(s.root)))
	if err != nil || !found {
		return err
	}
	var failed error
	for _, shard := range shards {
		if !shard.IsDir() || len(shard.Name()) != 2 {
			continue
		}
		directory := filepath.Join(s.root, shard.Name())
		files, err := os.ReadDir(directory)
		if err != nil {
			failed = errors.Join(failed, err)
			continue
		}
		for _, file := range files {
			_, ours := protocol.AssetBlobKey(file.Name())
			ours = ours || strings.HasPrefix(file.Name(), ".") && strings.HasSuffix(file.Name(), partSuffix)
			if ours && !named[file.Name()] {
				s.setChecked(file.Name(), false)
				failed = errors.Join(failed, outcome.Removed(os.Remove(filepath.Join(directory, file.Name()))))
			}
		}
	}
	return failed
}

func digest(body []byte) string {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

func publish(path string, body []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("create the directory of a static file: %w", err)
	}
	temporary, err := os.CreateTemp(filepath.Dir(path), ".*"+partSuffix)
	if err != nil {
		return fmt.Errorf("create a static file: %w", err)
	}
	_, err = temporary.Write(body)
	err = errors.Join(err, temporary.Sync(), temporary.Chmod(0o644), temporary.Close())
	if err == nil {
		err = os.Rename(temporary.Name(), path)
	}
	if err != nil {
		_ = os.Remove(temporary.Name())
		return fmt.Errorf("write the static file %s: %w", path, err)
	}
	return nil
}
