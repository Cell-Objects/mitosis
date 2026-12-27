package client

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path"
	"slices"
	"time"

	"github.com/superfly/ltx"

	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/layout"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/ltxfmt"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/store"
)

const (
	TimestampKey           = "litestream-timestamp"
	TimestampKeyUnderscore = "litestream_timestamp"
)

const (
	multipartThreshold = 5 << 20
	maxKeys            = 1000
)

type ObjectConfig struct {
	Prefix       string
	TimestampKey string
	PartSize     int
	Log          *slog.Logger
}

type Object struct {
	store  store.Store
	config ObjectConfig
}

var _ Client = (*Object)(nil)

func NewObject(s store.Store, config ObjectConfig) *Object {
	if config.TimestampKey == "" {
		config.TimestampKey = TimestampKey
	}
	if config.Log == nil {
		config.Log = slog.Default()
	}
	config.PartSize = max(config.PartSize, multipartThreshold)
	return &Object{store: s, config: config}
}

func (c *Object) key(level int, minTXID, maxTXID ltx.TXID) string {
	return layout.ObjectKey(c.config.Prefix, level, minTXID, maxTXID)
}

func (c *Object) Locate(level int, minTXID, maxTXID ltx.TXID) string {
	return c.key(level, minTXID, maxTXID)
}

func (c *Object) each(ctx context.Context, opts store.ListOptions, fn func(store.Object) bool) error {
	for {
		page, err := c.store.List(ctx, opts)
		if err != nil {
			return err
		}
		for _, object := range page.Objects {
			if !fn(object) {
				return nil
			}
		}
		if page.NextToken == "" {
			return nil
		}
		opts.Token = page.NextToken
	}
}

func (c *Object) LTXFiles(ctx context.Context, level int, seek ltx.TXID) ([]ltx.FileInfo, error) {
	return c.LTXFilesBounded(ctx, level, seek, int(^uint(0)>>1))
}

func (c *Object) LTXFilesBounded(ctx context.Context, level int, seek ltx.TXID, limit int) ([]ltx.FileInfo, error) {
	if limit <= 0 {
		return nil, nil
	}
	var files []ltx.FileInfo
	err := c.each(ctx, store.ListOptions{
		Prefix:     layout.LevelPrefix(c.config.Prefix, level),
		StartAfter: layout.SeekKey(c.config.Prefix, level, seek),
		Limit:      min(limit, maxKeys),
	}, func(object store.Object) bool {
		minTXID, maxTXID, ok := ltxfmt.ParseFilename(path.Base(object.Key))
		if !ok || minTXID < seek {
			return true
		}
		files = append(files, ltx.FileInfo{
			Level: level, MinTXID: minTXID, MaxTXID: maxTXID,
			Size: object.Size, CreatedAt: object.Modified,
		})
		return len(files) < limit
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(files, compareFiles)
	return files, nil
}

func (c *Object) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID) ([]byte, error) {
	body, _, err := c.store.Get(ctx, c.key(level, minTXID, maxTXID))
	return body, err
}

func (c *Object) ReadRange(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, length uint64) ([]byte, error) {
	return c.store.GetRange(ctx, c.key(level, minTXID, maxTXID), offset, length)
}

func (c *Object) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, data []byte) (ltx.FileInfo, error) {
	return c.WriteLTXFileFrom(ctx, level, minTXID, maxTXID, bytes.NewReader(data), int64(len(data)))
}

var ErrTaken = errors.New("another file is there already, and it is not written over")

func (c *Object) WriteLTXFileFrom(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, src io.ReaderAt, size int64) (ltx.FileInfo, error) {
	first, err := readChunk(src, size, 0, int64(c.config.PartSize))
	if err != nil {
		return ltx.FileInfo{}, err
	}
	header, err := ltxfmt.ParseHeader(first)
	if err != nil {
		return ltx.FileInfo{}, err
	}
	timestamp, err := formatTimestamp(header.Timestamp)
	if err != nil {
		return ltx.FileInfo{}, err
	}
	metadata := store.Metadata{c.config.TimestampKey: timestamp}
	key := c.key(level, minTXID, maxTXID)
	if size < multipartThreshold {
		err = c.putOnce(ctx, key, first, metadata)
	} else {
		err = c.putParts(ctx, key, metadata, first, src, size)
	}
	if err != nil {
		return ltx.FileInfo{}, fmt.Errorf("replica: upload to %s: %w", key, err)
	}
	return ltx.FileInfo{
		Level: level, MinTXID: minTXID, MaxTXID: maxTXID,
		Size: size, CreatedAt: headerTime(header),
	}, nil
}

func (c *Object) putOnce(ctx context.Context, key string, body []byte, metadata store.Metadata) error {
	written := c.store.PutConditional(ctx, key, body, metadata, store.Condition{IfAbsent: true})
	switch written := written.(type) {
	case outcome.Applied:
		return nil
	case outcome.NotApplied:
		return written.Err
	case outcome.Rejected, outcome.Ambiguous:
		there, found, err := outcome.Get(store.Lookup(ctx, c.store, key))
		switch {
		case err != nil:
			return errors.Join(outcome.WriteErr(written), err)
		case !found:
			return outcome.WriteErr(written)
		case !bytes.Equal(there, body) && !samePages(there, body):
			return ErrTaken
		}
		return nil
	}
	return errors.New("the bucket gave no answer")
}

func samePages(a, b []byte) bool {
	left, err := ltxfmt.DecodeFile(a)
	if err != nil {
		return false
	}
	right, err := ltxfmt.DecodeFile(b)
	if err != nil {
		return false
	}
	return left.Header.MinTXID == right.Header.MinTXID && left.Header.MaxTXID == right.Header.MaxTXID &&
		left.Header.Commit == right.Header.Commit && left.Header.PageSize == right.Header.PageSize &&
		slices.EqualFunc(left.Pages, right.Pages, func(x, y ltxfmt.Page) bool { return x.Pgno == y.Pgno && bytes.Equal(x.Data, y.Data) })
}

func (c *Object) putParts(ctx context.Context, key string, metadata store.Metadata, part []byte, src io.ReaderAt, size int64) error {
	upload, err := c.store.BeginMultipart(ctx, key, metadata)
	if err != nil {
		return err
	}
	err = func() error {
		for offset := int64(0); ; {
			if err := upload.PutPart(ctx, part); err != nil {
				return err
			}
			offset += int64(len(part))
			if offset >= size {
				return upload.Complete(ctx)
			}
			if part, err = readChunk(src, size, offset, int64(c.config.PartSize)); err != nil {
				return err
			}
		}
	}()
	if err != nil {
		abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		if abortErr := upload.Abort(abortCtx); abortErr != nil {
			c.config.Log.Warn("failed LTX multipart upload could not be aborted", logline.Error(abortErr), "key", key)
		}
	}
	return err
}

func (c *Object) DeleteLTXFiles(ctx context.Context, files []ltx.FileInfo) error {
	keys := make([]string, len(files))
	for i, info := range files {
		keys[i] = c.key(info.Level, info.MinTXID, info.MaxTXID)
	}
	return c.delete(ctx, keys)
}

func (c *Object) DeleteAll(ctx context.Context) error {
	var keys []string
	err := c.each(ctx, store.ListOptions{Prefix: layout.RootPrefix(c.config.Prefix)}, func(object store.Object) bool {
		keys = append(keys, object.Key)
		return true
	})
	if err != nil {
		return err
	}
	return c.delete(ctx, keys)
}

func (c *Object) delete(ctx context.Context, keys []string) error {
	for batch := range slices.Chunk(keys, maxKeys) {
		if err := c.store.Delete(ctx, batch); err != nil {
			return err
		}
	}
	return nil
}

func (c *Object) HasAnyObject(ctx context.Context) outcome.Read[store.Object] {
	var first store.Object
	found := false
	err := c.each(ctx, store.ListOptions{Prefix: layout.RootPrefix(c.config.Prefix), Limit: 1}, func(object store.Object) bool {
		first, found = object, true
		return false
	})
	return outcome.FromLookup(first, found, err)
}

func (c *Object) MaxTXIDAllLevels(ctx context.Context) (highest ltx.TXID, err error) {
	err = c.each(ctx, store.ListOptions{Prefix: layout.RootPrefix(c.config.Prefix)}, func(object store.Object) bool {
		if _, maxTXID, ok := ltxfmt.ParseFilename(path.Base(object.Key)); ok {
			highest = max(highest, maxTXID)
		}
		return true
	})
	if err != nil {
		return 0, err
	}
	return highest, nil
}

const maxTimestamp = 8210266876799999

func formatTimestamp(unixMillis int64) (string, error) {
	if unixMillis > maxTimestamp {
		return "", errors.New("LTX timestamp is outside the RFC3339 range")
	}
	t := time.UnixMilli(max(unixMillis, 0)).UTC()
	text := t.Format(time.RFC3339Nano)
	if t.Year() > 9999 {
		text = "+" + text
	}
	return text, nil
}
