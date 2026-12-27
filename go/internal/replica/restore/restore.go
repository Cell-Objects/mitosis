package restore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/superfly/ltx"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/internal/ordered"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/ltxerr"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const downloadConcurrency = 64

type Stats struct {
	Objects               int
	Bytes                 uint64
	ByLevel               map[int]int
	Plan, Download, Apply time.Duration
	MaxTXID               ltx.TXID
	Sum                   ltx.Checksum
}

type Files interface {
	OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID) ([]byte, error)
}

type Slots []chan struct{}

func NewSlots(n int) Slots { return Slots{make(chan struct{}, n)} }

func (s Slots) acquire(ctx context.Context) error {
	for taken, slot := range s {
		select {
		case slot <- struct{}{}:
		case <-ctx.Done():
			s[:taken].release()
			return ctx.Err()
		}
	}
	return nil
}

func (s Slots) release() {
	for _, slot := range s {
		<-slot
	}
}

func (s Slots) Do(ctx context.Context, request func()) error {
	if err := s.acquire(ctx); err != nil {
		return err
	}
	defer s.release()
	request()
	return nil
}

func FromPlan(ctx context.Context, c Files, output string, plan []ltx.FileInfo, slots Slots) (Stats, error) {
	if slots == nil {
		slots = NewSlots(1)
	}
	if err := requireAbsent(output); err != nil {
		return Stats{}, err
	}
	return fromPlan(ctx, c, output, plan, slots)
}

func requireAbsent(output string) error {
	_, exists, err := outcome.Get(outcome.File(os.Stat(output)))
	if err != nil {
		return err
	}
	if exists {
		return fmt.Errorf("cannot restore, output path already exists: %s", output)
	}
	return nil
}

func fromPlan(ctx context.Context, c Files, output string, plan []ltx.FileInfo, slots Slots) (Stats, error) {
	stats := Stats{Objects: len(plan), ByLevel: map[int]int{}}
	for _, info := range plan {
		if info.Size < ltx.HeaderSize {
			return Stats{}, fmt.Errorf("invalid ltx file: level=%d min=%s max=%s has size %d bytes (minimum %d)",
				info.Level, info.MinTXID, info.MaxTXID, info.Size, ltx.HeaderSize)
		}
		stats.Bytes += uint64(info.Size)
		stats.ByLevel[info.Level]++
		stats.MaxTXID = max(stats.MaxTXID, info.MaxTXID)
	}

	started := time.Now()
	files, err := ordered.Collect(ctx, len(plan), downloadConcurrency,
		func(ctx context.Context, i int) ([]byte, error) {
			if err := slots.acquire(ctx); err != nil {
				return nil, err
			}
			defer slots.release()
			body, found, err := outcome.Get(outcome.File(c.OpenLTXFile(ctx, plan[i].Level, plan[i].MinTXID, plan[i].MaxTXID)))
			if err != nil {
				return nil, fmt.Errorf("open ltx file: %w", err)
			}
			if !found {
				return nil, ltxerr.ErrLTXMissing
			}
			return body, nil
		})
	if err != nil {
		return Stats{}, err
	}
	stats.Download = time.Since(started)
	if len(files) == 0 {
		return Stats{}, errors.New("no matching backup files available")
	}

	started = time.Now()
	image, sum, err := buildImage(files)
	if err != nil {
		return Stats{}, err
	}
	if err := os.MkdirAll(filepath.Dir(output), 0o777); err != nil {
		return Stats{}, err
	}
	if err := writeFileAtomic(output, image); err != nil {
		return Stats{}, err
	}
	stats.Apply, stats.Sum = time.Since(started), sum
	return stats, nil
}

func writeFileAtomic(path string, data []byte) error {
	temporary := path + ".tmp"
	err := func() error {
		file, err := os.Create(temporary)
		if err != nil {
			return err
		}
		_, err = file.Write(data)
		if err == nil {
			err = file.Sync()
		}
		if closeErr := file.Close(); err == nil {
			err = closeErr
		}
		if err != nil {
			return err
		}
		return os.Rename(temporary, path)
	}()
	if err != nil {
		if left := outcome.Removed(os.Remove(temporary)); left != nil && trace.Replica.On() {
			trace.Replica.Event(context.Background(), "replica.restore.scratch_left", slog.String("path", temporary), trace.Err(left))
		}
	}
	return err
}
