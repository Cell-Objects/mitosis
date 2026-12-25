package client

import (
	"cmp"
	"context"
	"errors"
	"io"
	"slices"
	"time"

	"github.com/superfly/ltx"
)

var ErrNoFileUpload = errors.New("the replica does not support file uploads")

type Client interface {
	LTXFiles(ctx context.Context, level int, seek ltx.TXID) ([]ltx.FileInfo, error)
	LTXFilesBounded(ctx context.Context, level int, seek ltx.TXID, limit int) ([]ltx.FileInfo, error)
	OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID) ([]byte, error)
	ReadRange(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, length uint64) ([]byte, error)
	WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, data []byte) (ltx.FileInfo, error)
	WriteLTXFileFrom(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, src io.ReaderAt, size int64) (ltx.FileInfo, error)
	DeleteLTXFiles(ctx context.Context, files []ltx.FileInfo) error
	DeleteAll(ctx context.Context) error
}

func compareFiles(a, b ltx.FileInfo) int {
	return cmp.Or(cmp.Compare(a.MinTXID, b.MinTXID), cmp.Compare(a.MaxTXID, b.MaxTXID))
}

func truncate(files []ltx.FileInfo, limit int) []ltx.FileInfo {
	return slices.Clip(files[:min(limit, len(files))])
}

func headerTime(header ltx.Header) time.Time { return time.UnixMilli(max(header.Timestamp, 0)) }

func readChunk(src io.ReaderAt, size, offset, limit int64) ([]byte, error) {
	chunk := make([]byte, min(limit, size-offset))
	if n, err := src.ReadAt(chunk, offset); n < len(chunk) {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return chunk, nil
}
