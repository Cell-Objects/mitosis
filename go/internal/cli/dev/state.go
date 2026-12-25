package devcmd

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

const stateDirectory = ".cellobjects/dev"

type devState struct{ path string }

func stateOf(project string) devState {
	return devState{path: filepath.Join(project, stateDirectory)}
}

func (s devState) discard() (bool, error) {
	if !endsWithStateDirectory(s.path) {
		return false, fmt.Errorf("refusing to discard %s, which is not a cellobjects dev state directory", s.path)
	}
	failed := func(err error) (bool, error) {
		return false, fmt.Errorf("discard local state directory %s: %w", s.path, err)
	}
	info, found, err := outcome.Get(outcome.File(os.Lstat(s.path)))
	switch {
	case err != nil:
		return failed(err)
	case !found:
		return false, nil
	case !info.IsDir() && info.Mode()&fs.ModeSymlink == 0:
		return failed(syscall.ENOTDIR)
	}
	if err := os.RemoveAll(s.path); err != nil {
		return failed(err)
	}
	return true, nil
}

func endsWithStateDirectory(path string) bool {
	components := slices.DeleteFunc(strings.Split(path, "/"), func(component string) bool {
		return component == "" || component == "."
	})
	return len(components) >= 2 && slices.Equal(components[len(components)-2:], strings.Split(stateDirectory, "/"))
}

func (s devState) prepare() error {
	for _, directory := range []string{s.path, s.runtime()} {
		if err := os.MkdirAll(directory, 0o777); err != nil {
			return fmt.Errorf("create local state directory %s: %w", directory, err)
		}
	}
	return nil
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
