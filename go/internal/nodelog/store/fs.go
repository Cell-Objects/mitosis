package store

import (
	"os"
	"syscall"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type DirEntry struct {
	Name  string
	IsDir bool
}

type FS interface {
	ReadFile(path string) ([]byte, error)
	ReadDir(path string) ([]DirEntry, error)
	IsFile(path string) outcome.Read[bool]
	WriteFile(path string, data []byte) error
	SyncAll(path string) error
	Rename(from, to string) error
	RemoveFile(path string) error
	MkdirAll(path string) error
}

type OS struct{}

func (OS) ReadFile(path string) ([]byte, error) { return os.ReadFile(path) }

func (OS) ReadDir(path string) ([]DirEntry, error) {
	items, err := os.ReadDir(path)
	if err != nil {
		return nil, err
	}
	out := make([]DirEntry, len(items))
	for at, item := range items {
		out[at] = DirEntry{Name: item.Name(), IsDir: item.IsDir()}
	}
	return out, nil
}

func (OS) IsFile(path string) outcome.Read[bool] {
	info, err := os.Stat(path)
	if err != nil {
		return outcome.File(false, err)
	}
	return outcome.Found[bool]{Value: info.Mode().IsRegular()}
}

func (OS) WriteFile(path string, data []byte) error { return os.WriteFile(path, data, 0o666) }

func (OS) SyncAll(path string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = file.Close() }()
	return file.Sync()
}

func (OS) Rename(from, to string) error { return os.Rename(from, to) }

func (OS) RemoveFile(path string) error {
	if err := syscall.Unlink(path); err != nil {
		return &os.PathError{Op: "unlink", Path: path, Err: err}
	}
	return nil
}

func (OS) MkdirAll(path string) error { return os.MkdirAll(path, 0o777) }
