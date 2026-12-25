package tidy

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/superfly/ltx"

	"github.com/Cell-Objects/mitosis-go/go/internal/history/contents"
	"github.com/Cell-Objects/mitosis-go/go/internal/history/shelf"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/ltxfmt"
)

const (
	Merged = 2
	Copy   = 9
)

var ErrDiffers = errors.New("the merged package differs from the ones it was made of")

type Put func(ctx context.Context, level int, from, to uint64, src io.ReaderAt, size int64) error

func Merge(ctx context.Context, s shelf.Shelf, packages []contents.Package, folder uint64, path string, put Put) (contents.Package, error) {
	if len(packages) == 0 {
		return contents.Package{}, errors.New("nothing to merge")
	}
	file, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".*")
	if err != nil {
		return contents.Package{}, err
	}
	defer func() {
		_ = file.Close()
		_ = os.Remove(file.Name())
	}()
	readers := make([]io.Reader, len(packages))
	for i, p := range packages {
		readers[i] = s.Reader(ctx, p)
	}
	if _, err := ltxfmt.Compact(file, readers, ltxfmt.CompactOptions{KeepSums: true}); err != nil {
		return contents.Package{}, fmt.Errorf("merge: %w", err)
	}
	size, err := file.Seek(0, io.SeekEnd)
	if err != nil {
		return contents.Package{}, err
	}
	merged := contents.Package{Folder: folder, Level: Merged, From: packages[0].From, To: packages[len(packages)-1].To, Bytes: size}
	if merged.From == 1 {
		merged.Level = Copy
	}
	made := func() io.Reader { return io.NewSectionReader(file, 0, size) }
	if err := compare(ctx, s, packages, merged, made()); err != nil {
		return contents.Package{}, err
	}
	if err := put(ctx, merged.Level, merged.From, merged.To, file, size); err != nil {
		return contents.Package{}, err
	}
	if err := same(made(), s.Reader(ctx, merged)); err != nil {
		err = fmt.Errorf("the merged package of saves %d to %d did not arrive as it was sent: %w", merged.From, merged.To, err)
		return contents.Package{}, errors.Join(err, s.Delete(ctx, []contents.Package{merged}, nil))
	}
	return merged, nil
}

func same(sent, stored io.Reader) error {
	a, b := sha256.New(), sha256.New()
	if _, err := io.Copy(a, sent); err != nil {
		return err
	}
	if _, err := io.Copy(b, stored); err != nil {
		return err
	}
	if !bytes.Equal(a.Sum(nil), b.Sum(nil)) {
		return ErrDiffers
	}
	return nil
}

type sum [16]byte

func sumOf(page []byte) sum {
	whole := sha256.Sum256(page)
	return sum(whole[:16])
}

func compare(ctx context.Context, s shelf.Shelf, packages []contents.Package, merged contents.Package, made io.Reader) error {
	pages := map[uint32]sum{}
	var last ltx.Header
	for _, p := range packages {
		header, _, err := each(s.Reader(ctx, p), func(number uint32, page []byte) error {
			pages[number] = sumOf(page)
			return nil
		})
		if err != nil {
			return fmt.Errorf("compare: read the package of saves %d to %d: %w", p.From, p.To, err)
		}
		last = header
	}
	for number := range pages {
		if number > last.Commit {
			delete(pages, number)
		}
	}
	header, _, err := each(made, func(number uint32, page []byte) error {
		if want, ok := pages[number]; !ok || want != sumOf(page) {
			return fmt.Errorf("%w: page %d", ErrDiffers, number)
		}
		delete(pages, number)
		return nil
	})
	switch {
	case err != nil:
		return fmt.Errorf("compare: read the merged package of saves %d to %d: %w", merged.From, merged.To, err)
	case len(pages) > 0:
		return fmt.Errorf("%w: %d pages are missing", ErrDiffers, len(pages))
	case header.Commit != last.Commit || header.PageSize != last.PageSize:
		return fmt.Errorf("%w: %d pages of %d bytes, and not %d of %d", ErrDiffers, header.Commit, header.PageSize, last.Commit, last.PageSize)
	case uint64(header.MinTXID) != merged.From || uint64(header.MaxTXID) != merged.To:
		return fmt.Errorf("%w: saves %d to %d, and not %d to %d", ErrDiffers, header.MinTXID, header.MaxTXID, merged.From, merged.To)
	}
	return nil
}

func each(from io.Reader, page func(number uint32, data []byte) error) (ltx.Header, ltx.Checksum, error) {
	decoder := ltxfmt.NewDecoder(from)
	if err := decoder.DecodeHeader(); err != nil {
		return ltx.Header{}, 0, err
	}
	header := decoder.Header()
	data := make([]byte, header.PageSize)
	for {
		at, ok, err := decoder.DecodePage(data)
		if err != nil {
			return ltx.Header{}, 0, err
		}
		if !ok {
			err := decoder.Close()
			return header, decoder.Trailer().PostApplyChecksum, err
		}
		if err := page(at.Pgno, data); err != nil {
			return ltx.Header{}, 0, err
		}
	}
}
