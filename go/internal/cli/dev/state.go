package devcmd

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

const stateDirectory = ".cellobjects/dev"

type devState struct{ path string }

func openState(project string) (devState, error) {
	state := devState{path: filepath.Join(project, stateDirectory)}
	return state, filepath.WalkDir(filepath.Dir(state.path), func(path string, entry fs.DirEntry, err error) error {
		if err == nil && !entry.IsDir() && !entry.Type().IsRegular() {
			return fmt.Errorf("%s is a link or a special file, which `cellobjects dev` never makes; remove it", path)
		}
		return outcome.Removed(err)
	})
}

func (s devState) discard() (bool, error) {
	failed := func(err error) (bool, error) {
		return false, fmt.Errorf("discard local state directory %s: %w", s.path, err)
	}
	info, found, err := outcome.Get(outcome.File(os.Lstat(s.path)))
	switch {
	case err != nil:
		return failed(err)
	case !found:
		return false, nil
	case !info.IsDir():
		return failed(syscall.ENOTDIR)
	}
	if err := os.RemoveAll(s.path); err != nil {
		return failed(err)
	}
	return true, nil
}

func (s devState) prepare() error {
	failed := func(err error) error { return fmt.Errorf("create local state directory %s: %w", s.path, err) }
	if err := os.MkdirAll(s.runtime(), 0o700); err != nil {
		return failed(err)
	}
	if err := os.Chmod(s.path, 0o700); err != nil {
		return failed(err)
	}
	if err := createFile(filepath.Join(filepath.Dir(s.path), ".gitignore"), "*\n"); err != nil {
		return failed(err)
	}
	return nil
}

func createFile(path, text string) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errors.Is(err, fs.ErrExist) {
		return nil
	}
	if err != nil {
		return err
	}
	_, err = file.WriteString(text)
	return errors.Join(err, file.Close())
}

func (s devState) runtime() string { return filepath.Join(s.path, "runtime") }

func (s devState) openDatabase(ctx context.Context) (string, error) {
	directory, err := canonicalPath(s.path)
	if err != nil {
		return "", fmt.Errorf("resolve the local state directory: %w", err)
	}
	database := filepath.Join(directory, "objects.sqlite3")
	store, err := bucket.OpenDev(database)
	if err != nil {
		return "", err
	}
	err = common.ValidateBucket(ctx, store)
	if err == nil {
		err = store.ProbeCAS(ctx)
	}
	if closed := store.Close(); err == nil {
		err = closed
	}
	return database, err
}

func canonicalPath(path string) (string, error) {
	if !filepath.IsAbs(path) {
		directory, err := os.Getwd()
		if err != nil {
			return "", err
		}
		path = directory + "/" + path
	}
	return filepath.EvalSymlinks(path)
}
