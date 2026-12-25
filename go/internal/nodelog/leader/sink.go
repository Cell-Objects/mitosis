package leader

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/bundle"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/client"
	"github.com/Cell-Objects/mitosis-go/go/internal/testhooks"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const bundleReads = 16

func (m *Manager) BundleActive() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return !m.closing && m.installed != nil
}

func (m *Manager) PutBundle(ctx context.Context, entries []bundle.Entry) bool {
	m.mu.Lock()
	flusher := m.installed
	if m.closing || flusher == nil {
		closing := m.closing
		m.mu.Unlock()
		m.decided(ctx, "nodelog.leader.bundle.refused", "closing, or no ensemble", slog.Bool("closing", closing), slog.Int("entries", len(entries)))
		return false
	}
	m.flushes++
	seq := m.bundleSeq
	m.bundleSeq++
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.flushes--
	}()

	body, rows, err := bundleRows(entries)
	if err != nil {
		m.Log.Warn("bundle encode failed", logline.Error(err))
		return false
	}
	epoch := flusher.record.Epoch
	key := fmt.Sprintf("log/%s/bundle/e%d-%08d.ltxb", m.Session, epoch, seq)
	if err := m.Bucket.Put(ctx, key, body); err != nil {
		m.Log.Warn("bundle put failed", "key", key, logline.Error(err))
		m.decided(ctx, "nodelog.leader.bundle.refused", "put failed", slog.String("key", key), trace.Err(err))
		return false
	}
	testhooks.PauseCells("bundle.put", func() []string {
		cells := make([]string, len(entries))
		for at, entry := range entries {
			cells[at] = entry.Cell
		}
		return cells
	}, func() string { return "key=" + key })
	open, err := m.stillOpen(ctx, epoch)
	if !open {
		if err != nil {
			flusher.degrade("record unreadable under a bundle flush")
			m.Log.Warn("bundle flush not credited: record unreadable", "key", key, logline.Error(err))
			m.decided(ctx, "nodelog.leader.bundle.refused", "record unreadable under the flush", slog.String("key", key), trace.Epoch(epoch), trace.Err(err))
			return false
		}
		flusher.degrade("record moved under a bundle flush")
		m.Log.Warn("bundle flush not credited: record moved", "key", key)
		m.decided(ctx, "nodelog.leader.bundle.refused", "record moved under the flush", slog.String("key", key), trace.Epoch(epoch))
		return false
	}
	m.index.insert(key, rows)
	m.decided(ctx, "nodelog.leader.bundle", "credited", slog.String("key", key), trace.Epoch(epoch), slog.Int("rows", len(rows)),
		slog.Int("bytes", len(body)))
	return true
}

func (m *Manager) stillOpen(ctx context.Context, epoch uint64) (bool, error) {
	found, ok, err := outcome.Get(m.Records.Read(ctx, m.Session))
	if err != nil {
		return false, err
	}
	var log *logtier.LogRecord
	if ok {
		log = &found.Log
	}
	return logtier.BundleCreditAllowed(log, epoch), nil
}

func (m *Manager) RowsFor(ctx context.Context, cell string, epoch uint64) ([]client.LocatedRow, error) {
	located, dropped, droppedThrough, anyDropped := m.index.cellRows(cell, epoch)
	covered := m.Coverage.CoveredTxid(ctx, cell, epoch, droppedThrough)
	if anyDropped && covered < droppedThrough {
		read, err := m.readRows(ctx, dropped, cell, epoch)
		if err != nil {
			return nil, err
		}
		located = append(located, read...)
	}
	out := located[:0]
	for _, row := range located {
		if row.Row.TXID > covered {
			out = append(out, row)
		}
	}
	return out, nil
}

func (m *Manager) readRows(ctx context.Context, keys []string, cell string, epoch uint64) ([]client.LocatedRow, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	found := make([][]bundle.Row, len(keys))
	slots := make(chan struct{}, bundleReads)
	var readers sync.WaitGroup
	for at, key := range keys {
		slots <- struct{}{}
		if ctx.Err() != nil {
			break
		}
		readers.Go(func() {
			defer func() { <-slots }()
			read := m.Bucket.Lookup(ctx, key)
			if trace.NodeLog.On() {
				trace.NodeLog.Event(ctx, "nodelog.leader.bundle.read", trace.Answer(read, slog.String("key", key), trace.Cell(cell), trace.Epoch(epoch))...)
			}
			var err error
			switch read := read.(type) {
			case outcome.Found[[]byte]:
				found[at], err = bundle.DecodeRows(read.Value)
			case outcome.Absent[[]byte]:
			case outcome.Failed[[]byte]:
				err = read.Err
			}
			if err != nil {
				cancel(fmt.Errorf("read the rows of %s: %w", key, err))
			}
		})
	}
	readers.Wait()
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	var out []client.LocatedRow
	for at, rows := range found {
		out = appendLocated(out, keys[at], rows, cell, epoch)
	}
	return out, nil
}

type bundleCache struct {
	mu   sync.Mutex
	key  string
	body []byte
}

func (m *Manager) FetchBundle(ctx context.Context, key string) ([]byte, error) {
	m.cache.mu.Lock()
	cached, body := m.cache.key, m.cache.body
	m.cache.mu.Unlock()
	if cached == key {
		return body, nil
	}
	body, found, err := outcome.Get(m.Bucket.Lookup(ctx, key))
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, fmt.Errorf("bundle %s vanished", key)
	}
	m.cache.mu.Lock()
	defer m.cache.mu.Unlock()
	m.cache.key, m.cache.body = key, body
	return body, nil
}

func (m *Manager) FetchBundleRange(ctx context.Context, located client.LocatedRow, offset, length uint64) ([]byte, error) {
	row := located.Row
	length = min(length, row.Len-min(row.Len, offset))
	if length == 0 {
		return nil, nil
	}
	if offset > math.MaxUint64-row.Offset {
		return nil, errors.New("bundle row range overflows")
	}
	read, found, err := outcome.Get(m.Bucket.GetBlob(ctx, located.Source, bucket.Bounded(row.Offset+offset, length), bucket.BlobConditions{}))
	if err != nil {
		return nil, err
	}
	if !found || read.Object == nil {
		return nil, fmt.Errorf("bundle %s vanished", located.Source)
	}
	defer func() { _ = read.Object.Body.Close() }()
	body, err := io.ReadAll(read.Object.Body)
	if err != nil {
		return nil, err
	}
	if uint64(len(body)) != length {
		return nil, errors.New("bundle row range is short")
	}
	return body, nil
}
