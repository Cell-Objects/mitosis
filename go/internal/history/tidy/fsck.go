package tidy

import (
	"context"
	"fmt"
	"math"

	"github.com/superfly/ltx"

	"github.com/Cell-Objects/mitosis-go/go/internal/history/shelf"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/ltxerr"
)

func Fsck(ctx context.Context, s shelf.Shelf) (shelf.Room, bool, error) {
	room, found, err := outcome.Get(s.Read(ctx, math.MaxUint64))
	if err != nil || !found {
		return room, false, err
	}
	pages := map[uint32]ltx.Checksum{}
	var last ltx.Header
	var sum ltx.Checksum
	for _, p := range room.Packages {
		var changed []uint32
		header, after, err := each(s.Reader(ctx, p), func(number uint32, page []byte) error {
			pages[number] = ltx.ChecksumPage(number, page)
			changed = append(changed, number)
			return nil
		})
		if err != nil {
			return room, true, fmt.Errorf("saves %d to %d: %w", p.From, p.To, err)
		}
		if uint64(header.MinTXID) != p.From || uint64(header.MaxTXID) != p.To {
			return room, true, fmt.Errorf("saves %d to %d: the package holds %d to %d: %w", p.From, p.To, header.MinTXID, header.MaxTXID, ltxerr.ErrLTXCorrupted)
		}
		if header.MinTXID == last.MaxTXID+1 && sum != 0 && !header.NoChecksum() && header.PreApplyChecksum != sum {
			return room, true, fmt.Errorf("save %d goes on from another room than save %d left: %w", p.From, last.MaxTXID, ltxerr.ErrChecksumMismatch)
		}
		for number := header.Commit + 1; number <= last.Commit; number++ {
			delete(pages, number)
		}
		last, sum = header, after
	}
	whole := ltx.Checksum(ltx.ChecksumFlag)
	for number := uint32(1); number <= last.Commit; number++ {
		if page, ok := pages[number]; ok {
			whole = ltx.ChecksumFlag | (whole ^ page)
		} else if number != last.LockPgno() {
			return room, true, fmt.Errorf("page %d is in no package: %w", number, ltxerr.ErrLTXCorrupted)
		}
	}
	if sum != 0 && whole != sum || room.Sum != 0 && sum != 0 && uint64(sum) != room.Sum {
		return room, true, fmt.Errorf("the room has sum %s at save %d, its last package says %s and its head %016x: %w", whole, room.UpTo, sum, room.Sum, ltxerr.ErrChecksumMismatch)
	}
	room.Sum = uint64(sum)
	return room, true, nil
}
