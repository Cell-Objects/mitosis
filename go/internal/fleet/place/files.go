package place

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

const (
	idFile       = "place-id"
	runsFile     = "runs"
	fragmentsDir = "peerlog"
	asidePrefix  = "peerlog-of-"
)

const (
	fileLimit = 4 << 10
	runsLimit = keptRuns * 130
)

var cut = func(string) error { return nil }

var errCut = errors.New("cut")

func writeFile(dir, name string, body func(temporary string) ([]byte, error)) (err error) {
	temporary := filepath.Join(dir, name+".tmp")
	step := func(what string) error { return cut(name + " " + what) }
	if err := step("create"); err != nil {
		return err
	}
	file, err := os.OpenFile(temporary, os.O_WRONLY|os.O_CREATE|os.O_TRUNC|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = file.Close()
			_ = os.Remove(temporary)
		}
	}()
	if err := step("write"); err != nil {
		cleanup = false
		_ = file.Close()
		return err
	}
	content, err := body(temporary)
	if err != nil {
		return err
	}
	if _, err := file.Write(content); err != nil {
		return err
	}
	if err := step("sync"); err != nil {
		cleanup = false
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	cleanup = false
	if err := step("rename"); err != nil {
		return err
	}
	if err := os.Rename(temporary, filepath.Join(dir, name)); err != nil {
		_ = os.Remove(temporary)
		return err
	}
	if err := step("dirsync"); err != nil {
		return err
	}
	return syncDir(dir)
}

func syncDir(dir string) error {
	directory, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() { _ = directory.Close() }()
	return directory.Sync()
}

func readSmall(path string, limit int64) ([]byte, error) {
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	body, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err == nil && int64(len(body)) > limit {
		err = fmt.Errorf("longer than %d bytes", limit)
	}
	return body, err
}

func exists(path string) (bool, error) {
	_, found, err := outcome.Get(outcome.File(os.Lstat(path)))
	return found, err
}

type identity struct {
	lasting string
	inode   uint64
	birthNs int64
}

var identify = statIdentity
