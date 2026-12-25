package store

import (
	"cmp"
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

const (
	stateFile    = "state.json"
	stateTmpFile = "state.json.tmp"
	batchSuffix  = ".batch"
)

type recoveryGap struct {
	fragmentEpoch uint64
	suspectEnd    uint64
	unknown       bool
}

type loadedState struct {
	state wire.FollowerState
	gap   *recoveryGap
}

type batchScan struct {
	batches    []wire.CommittedBatch
	unreadable []uint64
	unknown    bool
}

func parseSeq(text string) (uint64, bool) {
	text = strings.TrimPrefix(text, "+")
	if text == "" || text[0] == '+' {
		return 0, false
	}
	seq, err := strconv.ParseUint(text, 10, 64)
	return seq, err == nil
}

func batchRange(name, suffix string) (first, last uint64, ok bool) {
	stem, ok := strings.CutSuffix(name, suffix)
	if !ok {
		return 0, 0, false
	}
	left, right, ok := strings.Cut(stem, "-")
	if !ok {
		return 0, 0, false
	}
	first, firstOK := parseSeq(left)
	last, lastOK := parseSeq(right)
	if !firstOK || !lastOK {
		return 0, 0, false
	}
	return first, last, true
}

func (s *Store) readDir(dir string) ([]DirEntry, error) {
	items, _, err := outcome.Get(outcome.File(s.fs.ReadDir(dir)))
	return items, err
}

func (s *Store) scanBatches(leader string) (batchScan, error) {
	dir := s.dir(leader)
	items, err := s.readDir(dir)
	if err != nil {
		return batchScan{}, err
	}
	var scan batchScan
	for _, item := range items {
		path := filepath.Join(dir, item.Name)
		if !strings.HasSuffix(item.Name, batchSuffix) {
			continue
		}
		if !utf8.ValidString(item.Name) {
			scan.unknown = true
			s.log.Warn("follower batch has a non-UTF-8 name", "leader", leader, "path", path)
			continue
		}
		first, last, ok := batchRange(item.Name, batchSuffix)
		if !ok {
			scan.unknown = true
			s.log.Warn("follower batch name does not contain a valid range", "leader", leader, "path", path)
			continue
		}
		if first > last {
			scan.unknown = true
			s.log.Warn("follower batch name contains a reversed range", "leader", leader, "path", path)
			continue
		}
		data, err := s.fs.ReadFile(path)
		if err != nil {
			return batchScan{}, fmt.Errorf("read follower batch %s: %w", path, err)
		}
		batch, err := wire.DecodeCommittedBatch(data)
		if err != nil {
			scan.unreadable = append(scan.unreadable, last)
			s.log.Warn("invalid committed follower batch ignored", "leader", leader, "path", path, logline.Error(err))
			continue
		}
		if firstSeq(batch) != first || lastSeq(batch) != last {
			scan.unreadable = append(scan.unreadable, last)
			s.log.Warn("follower batch filename does not match its committed range", "leader", leader, "path", path)
			continue
		}
		scan.batches = append(scan.batches, batch)
	}
	slices.SortStableFunc(scan.batches, func(a, b wire.CommittedBatch) int {
		return cmp.Compare(firstSeq(a), firstSeq(b))
	})
	return scan, nil
}

func firstSeq(batch wire.CommittedBatch) uint64 { return batch.Entries[0].Seq }

func lastSeq(batch wire.CommittedBatch) uint64 { return batch.Entries[len(batch.Entries)-1].Seq }

func (scan batchScan) recoveryGap(state wire.FollowerState) *recoveryGap {
	if state.FragmentEpoch == 0 {
		return nil
	}
	if scan.unknown {
		return &recoveryGap{fragmentEpoch: state.FragmentEpoch, unknown: true}
	}
	var suspect uint64
	for _, batch := range scan.batches {
		if batch.State.FragmentEpoch == state.FragmentEpoch {
			suspect = max(suspect, batch.State.End)
		}
	}
	for _, last := range scan.unreadable {
		suspect = max(suspect, last)
	}
	if suspect <= state.End {
		return nil
	}
	return &recoveryGap{fragmentEpoch: state.FragmentEpoch, suspectEnd: suspect}
}

func recoverState(seed wire.FollowerState, batches []wire.CommittedBatch) wire.FollowerState {
	if seed.FragmentEpoch == 0 {
		return seed
	}
	var fragment, candidates []wire.CommittedBatch
	for _, batch := range batches {
		if batch.State.FragmentEpoch != seed.FragmentEpoch {
			continue
		}
		fragment = append(fragment, batch)
		if batch.State.End > seed.End {
			candidates = append(candidates, batch)
		}
	}
	slices.SortStableFunc(candidates, func(a, b wire.CommittedBatch) int {
		return cmp.Compare(b.State.End, a.State.End)
	})
	for _, candidate := range candidates {
		covered := max(seed.End, candidate.State.Base)
		for _, batch := range fragment {
			if lastSeq(batch) <= covered {
				continue
			}
			if first := firstSeq(batch); first > covered && first-covered > 1 {
				break
			}
			covered = lastSeq(batch)
		}
		if covered >= candidate.State.End {
			return wire.FollowerState{
				FragmentEpoch: seed.FragmentEpoch,
				Base:          max(seed.Base, candidate.State.Base),
				End:           candidate.State.End,
				SealedTo:      max(seed.SealedTo, candidate.State.SealedTo),
			}
		}
	}
	return seed
}
