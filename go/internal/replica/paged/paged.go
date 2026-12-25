package paged

import (
	"context"
	"encoding/binary"

	"github.com/superfly/ltx"

	"github.com/Cell-Objects/mitosis-go/go/internal/replica/internal/ordered"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/ltxerr"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/ltxfmt"
)

const (
	tailFetch        = 256 << 10
	indexConcurrency = 32
)

type Files interface {
	ReadRange(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, length uint64) ([]byte, error)
}

func FetchPageIndex(ctx context.Context, c Files, info ltx.FileInfo) ([]ltxfmt.PageFrame, error) {
	if info.Size < ltxfmt.FooterSize {
		return nil, ltxerr.ErrLTXCorrupted
	}
	size := uint64(info.Size)
	tailStart := size - min(tailFetch, size)
	tail, err := c.ReadRange(ctx, info.Level, info.MinTXID, info.MaxTXID, tailStart, size-tailStart)
	if err != nil {
		return nil, err
	}
	if len(tail) < ltxfmt.FooterSize {
		return nil, ltxerr.ErrLTXCorrupted
	}
	length := binary.BigEndian.Uint64(tail[len(tail)-ltxfmt.FooterSize:])
	end := size - ltxfmt.FooterSize
	if length > end {
		return nil, ltxerr.ErrLTXCorrupted
	}
	start := end - length
	if start < tailStart {
		index, err := c.ReadRange(ctx, info.Level, info.MinTXID, info.MaxTXID, start, length)
		if err != nil {
			return nil, err
		}
		return ltxfmt.DecodePageIndex(index)
	}
	if end-tailStart > uint64(len(tail)) {
		return nil, ltxerr.ErrLTXCorrupted
	}
	return ltxfmt.DecodePageIndex(tail[start-tailStart : end-tailStart])
}

type Locator struct {
	Info         ltx.FileInfo
	Offset, Size uint64
}

type PageMap struct {
	PageSize uint32
	Commit   uint32
	Pages    map[uint32]Locator
}

func BuildPageMap(ctx context.Context, c Files, plan []ltx.FileInfo) (*PageMap, error) {
	if len(plan) == 0 {
		return nil, ltxerr.ErrTxNotAvailable
	}
	newest := plan[len(plan)-1]
	head, err := c.ReadRange(ctx, newest.Level, newest.MinTXID, newest.MaxTXID, 0, ltx.HeaderSize)
	if err != nil {
		return nil, err
	}
	header, err := ltxfmt.ParseHeader(head)
	if err != nil {
		return nil, err
	}
	indexes, err := ordered.Collect(ctx, len(plan), indexConcurrency,
		func(ctx context.Context, i int) ([]ltxfmt.PageFrame, error) {
			return FetchPageIndex(ctx, c, plan[i])
		})
	if err != nil {
		return nil, err
	}
	pages := map[uint32]Locator{}
	for i, index := range indexes {
		for _, frame := range index {
			if frame.Pgno <= header.Commit {
				pages[frame.Pgno] = Locator{plan[i], frame.Offset, frame.Size}
			}
		}
	}
	return &PageMap{PageSize: header.PageSize, Commit: header.Commit, Pages: pages}, nil
}
