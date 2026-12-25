package image

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"time"

	"github.com/superfly/ltx"

	"github.com/Cell-Objects/mitosis-go/go/internal/replica/ltxerr"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/ltxfmt"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/paged"
)

const Name = "object.db"

var ErrReadLimit = errors.New("it needs too much of the object's data")

type TooLargeError struct{ Bytes, Most int64 }

func (e TooLargeError) Error() string {
	return fmt.Sprintf("the object's database has %d MB, and one with more than %d MB cannot be shown", e.Bytes>>20, e.Most>>20)
}

type Limits struct {
	Block uint64
	Read  uint64
	Size  int64
}

type Image struct {
	SavedAt time.Time

	ctx    context.Context
	files  paged.Files
	limits Limits
	pages  *paged.PageMap
	blocks map[block][]byte
	read   uint64
	err    error
}

type block struct {
	level    int
	from, to ltx.TXID
	number   uint64
}

func Open(ctx context.Context, files paged.Files, plan []ltx.FileInfo, limits Limits) (*Image, error) {
	if len(plan) == 0 {
		return nil, ltxerr.ErrTxNotAvailable
	}
	newest := plan[len(plan)-1]
	head, err := files.ReadRange(ctx, newest.Level, newest.MinTXID, newest.MaxTXID, 0, ltx.HeaderSize)
	if err != nil {
		return nil, err
	}
	header, err := ltxfmt.ParseHeader(head)
	if err != nil || !ltx.IsValidPageSize(header.PageSize) {
		return nil, ltxerr.ErrLTXCorrupted
	}
	if size := int64(header.Commit) * int64(header.PageSize); size > limits.Size {
		return nil, TooLargeError{size, limits.Size}
	}
	pages, err := paged.BuildPageMap(ctx, files, plan)
	if err != nil {
		return nil, err
	}
	return &Image{SavedAt: time.UnixMilli(header.Timestamp).UTC(), ctx: ctx, files: files, limits: limits, pages: pages, blocks: map[block][]byte{}}, nil
}

func (i *Image) Size() int64 { return int64(i.pages.Commit) * int64(i.pages.PageSize) }

func (i *Image) Fetched() uint64 { return i.read }

func (i *Image) Err() error { return i.err }

func (i *Image) Open(name string) (fs.File, error) {
	if name != Name {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
	}
	return &file{image: i}, nil
}

func (i *Image) page(number uint32, data []byte) error {
	at, ok := i.pages.Pages[number]
	if !ok {
		return fmt.Errorf("page %d of %d is in no package: %w", number, i.pages.Commit, ltxerr.ErrLTXCorrupted)
	}
	frame, err := i.frame(at)
	if err != nil {
		return err
	}
	if got, err := ltxfmt.UnpackFrame(frame, data); err != nil || got != number {
		return fmt.Errorf("page %d, saved by %d: %w", number, at.Info.MaxTXID, ltxerr.ErrLTXCorrupted)
	}
	return nil
}

func (i *Image) frame(at paged.Locator) ([]byte, error) {
	size := uint64(at.Info.Size)
	if at.Offset > size || at.Size > size-at.Offset {
		return nil, ltxerr.ErrLTXCorrupted
	}
	frame := make([]byte, 0, at.Size)
	for from, end := at.Offset, at.Offset+at.Size; from < end; {
		number := from / i.limits.Block
		begin := number * i.limits.Block
		body, err := i.block(at.Info, number)
		if err != nil {
			return nil, err
		}
		upTo := min(end, begin+uint64(len(body)))
		frame = append(frame, body[from-begin:upTo-begin]...)
		from = upTo
	}
	return frame, nil
}

func (i *Image) block(info ltx.FileInfo, number uint64) ([]byte, error) {
	key := block{info.Level, info.MinTXID, info.MaxTXID, number}
	if body, ok := i.blocks[key]; ok {
		return body, nil
	}
	begin := number * i.limits.Block
	length := min(i.limits.Block, uint64(info.Size)-begin)
	if i.read+length > i.limits.Read {
		return nil, ErrReadLimit
	}
	i.read += length
	body, err := i.files.ReadRange(i.ctx, info.Level, info.MinTXID, info.MaxTXID, begin, length)
	switch {
	case err != nil:
		return nil, err
	case uint64(len(body)) != length:
		return nil, fmt.Errorf("%d bytes of a package came, and not %d: %w", len(body), length, ltxerr.ErrLTXCorrupted)
	}
	i.blocks[key] = body
	return body, nil
}

type file struct {
	image *Image
	at    int64
	page  []byte
	have  uint32
}

func (f *file) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekCurrent:
		offset += f.at
	case io.SeekEnd:
		offset += f.image.Size()
	}
	if offset < 0 {
		return 0, fs.ErrInvalid
	}
	f.at = offset
	return offset, nil
}

func (f *file) Read(into []byte) (int, error) {
	if f.at >= f.image.Size() {
		return 0, io.EOF
	}
	size := int64(f.image.pages.PageSize)
	if number := uint32(f.at/size) + 1; f.have != number {
		if f.page == nil {
			f.page = make([]byte, size)
		}
		f.have = 0
		if err := f.image.page(number, f.page); err != nil {
			if f.image.err == nil {
				f.image.err = err
			}
			return 0, err
		}
		f.have = number
	}
	n := copy(into, f.page[f.at%size:])
	f.at += int64(n)
	return n, nil
}

func (f *file) Close() error               { return nil }
func (f *file) Stat() (fs.FileInfo, error) { return info{f.image}, nil }

type info struct{ image *Image }

func (info) Name() string       { return Name }
func (i info) Size() int64      { return i.image.Size() }
func (info) Mode() fs.FileMode  { return 0o444 }
func (info) ModTime() time.Time { return time.Time{} }
func (info) IsDir() bool        { return false }
func (info) Sys() any           { return nil }
