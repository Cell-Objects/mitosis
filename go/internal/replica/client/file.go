package client

import (
	"context"
	"io"
	"log/slog"
	"os"
	"slices"

	"github.com/superfly/ltx"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/layout"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/ltxfmt"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

type File struct {
	root string
}

var _ Client = (*File)(nil)

func NewFile(root string) *File { return &File{root: root} }

func (c *File) LTXFiles(_ context.Context, level int, seek ltx.TXID) ([]ltx.FileInfo, error) {
	entries, _, err := outcome.Get(outcome.File(os.ReadDir(layout.LevelDir(c.root, level))))
	if err != nil {
		return nil, err
	}
	var files []ltx.FileInfo
	for _, entry := range entries {
		minTXID, maxTXID, ok := ltxfmt.ParseFilename(entry.Name())
		if !ok || minTXID < seek {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return nil, err
		}
		files = append(files, ltx.FileInfo{
			Level: level, MinTXID: minTXID, MaxTXID: maxTXID,
			Size: info.Size(), CreatedAt: info.ModTime(),
		})
	}
	slices.SortFunc(files, compareFiles)
	return files, nil
}

func (c *File) LTXFilesBounded(ctx context.Context, level int, seek ltx.TXID, limit int) ([]ltx.FileInfo, error) {
	files, err := c.LTXFiles(ctx, level, seek)
	return truncate(files, limit), err
}

func (c *File) Locate(level int, minTXID, maxTXID ltx.TXID) string {
	return layout.FilePath(c.root, level, minTXID, maxTXID)
}

func (c *File) OpenLTXFile(_ context.Context, level int, minTXID, maxTXID ltx.TXID) ([]byte, error) {
	return os.ReadFile(layout.FilePath(c.root, level, minTXID, maxTXID))
}

func (c *File) ReadRange(_ context.Context, level int, minTXID, maxTXID ltx.TXID, offset, length uint64) ([]byte, error) {
	file, err := os.Open(layout.FilePath(c.root, level, minTXID, maxTXID))
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	return io.ReadAll(io.NewSectionReader(file, int64(offset), int64(length)))
}

func (c *File) WriteLTXFile(_ context.Context, level int, minTXID, maxTXID ltx.TXID, data []byte) (ltx.FileInfo, error) {
	header, err := ltxfmt.ParseHeader(data)
	if err != nil {
		return ltx.FileInfo{}, err
	}
	if err := os.MkdirAll(layout.LevelDir(c.root, level), 0o777); err != nil {
		return ltx.FileInfo{}, err
	}
	name := layout.FilePath(c.root, level, minTXID, maxTXID)
	file, err := os.Create(name + ".tmp")
	if err != nil {
		return ltx.FileInfo{}, err
	}
	_, err = file.Write(data)
	if err := finish(file, err, name); err != nil {
		return ltx.FileInfo{}, err
	}
	return ltx.FileInfo{
		Level: level, MinTXID: minTXID, MaxTXID: maxTXID,
		Size: int64(len(data)), CreatedAt: headerTime(header),
	}, nil
}

func (c *File) WriteLTXFileFrom(_ context.Context, level int, minTXID, maxTXID ltx.TXID, src io.ReaderAt, size int64) (ltx.FileInfo, error) {
	head, err := readChunk(src, size, 0, ltx.HeaderSize)
	if err != nil {
		return ltx.FileInfo{}, err
	}
	header, err := ltxfmt.ParseHeader(head)
	if err != nil {
		return ltx.FileInfo{}, err
	}
	dir := layout.LevelDir(c.root, level)
	if err := os.MkdirAll(dir, 0o777); err != nil {
		return ltx.FileInfo{}, err
	}
	file, err := os.CreateTemp(dir, ".tmp")
	if err != nil {
		return ltx.FileInfo{}, err
	}
	n, err := io.Copy(file, io.NewSectionReader(src, 0, size))
	if err == nil && n != size {
		err = io.ErrUnexpectedEOF
	}
	if err := finish(file, err, layout.FilePath(c.root, level, minTXID, maxTXID)); err != nil {
		return ltx.FileInfo{}, err
	}
	return ltx.FileInfo{
		Level: level, MinTXID: minTXID, MaxTXID: maxTXID,
		Size: size, CreatedAt: headerTime(header),
	}, nil
}

func finish(file *os.File, err error, name string) error {
	if err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(file.Name(), name)
	}
	if err != nil {
		removeScratch(file.Name())
	}
	return err
}

func removeScratch(path string) {
	if err := os.Remove(path); err != nil && trace.Replica.On() {
		trace.Replica.Event(context.Background(), "replica.client.scratch_left", slog.String("path", path), trace.Err(err))
	}
}

func (c *File) DeleteLTXFiles(_ context.Context, files []ltx.FileInfo) error {
	for _, info := range files {
		if err := outcome.Removed(os.Remove(layout.FilePath(c.root, info.Level, info.MinTXID, info.MaxTXID))); err != nil {
			return err
		}
	}
	return nil
}

func (c *File) DeleteAll(context.Context) error { return os.RemoveAll(c.root) }
