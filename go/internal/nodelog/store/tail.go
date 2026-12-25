package store

import (
	"cmp"
	"context"
	"slices"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

func (s *Store) Tail(req wire.TailReq) (resp wire.TailResp, err error) {
	if trace.NodeLog.On() {
		began := time.Now()
		defer func() {
			traceStore(context.Background(), "nodelog.store.tail", req.Leader, resp.Range.FragmentEpoch, req, tailSummary(resp), err, began)
		}()
	}
	guard := s.guard(req.Leader)
	guard.Lock()
	defer guard.Unlock()
	return s.readTail(req.Leader)
}

func (s *Store) readTail(leader string) (wire.TailResp, error) {
	state, err := s.Load(leader)
	if err != nil {
		return wire.TailResp{}, err
	}
	scan, err := s.scanBatches(leader)
	if err != nil {
		return wire.TailResp{}, err
	}
	complete := !scan.unknown && s.recoveredRangeComplete(leader)
	entries := []wire.Entry{}
	for _, batch := range scan.batches {
		if batch.State.FragmentEpoch != state.FragmentEpoch {
			continue
		}
		for _, entry := range batch.Entries {
			if entry.Seq > state.Base {
				entries = append(entries, entry)
			}
		}
	}
	_, gone := s.fs.ReadDir(s.dir(leader))
	directory := outcome.File(struct{}{}, gone)
	traceDecision(context.Background(), "nodelog.store.tail.directory", leader, state.FragmentEpoch, "an absent directory makes the tail incomplete",
		trace.Answer(directory)...)
	if _, there, err := outcome.Get(directory); err != nil {
		return wire.TailResp{}, err
	} else if !there {
		complete = false
		if state.FragmentEpoch != 0 {
			s.log.Warn("follower directory could not be read while building a tail", "leader", leader, logline.Error(gone))
		}
	}
	slices.SortStableFunc(entries, func(a, b wire.Entry) int { return cmp.Compare(a.Seq, b.Seq) })
	entries = slices.CompactFunc(entries, func(a, b wire.Entry) bool { return a.Seq == b.Seq })
	return wire.TailResp{
		Range: wire.TailRange{
			FragmentEpoch: state.FragmentEpoch,
			Base:          state.Base,
			End:           state.End,
			Complete:      complete && wire.TailCoversSealedRange(state.Base, state.End, entries),
		},
		Entries: entries,
	}, nil
}
