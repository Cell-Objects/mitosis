package transport

import (
	"context"
	"log/slog"

	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

func (k AttemptKind) String() string {
	switch k {
	case AttemptFailed:
		return "failed"
	case AttemptAnswered:
		return "answered"
	case AttemptIncapable:
		return "incapable"
	}
	return "unknown"
}

func traceSettled(member string, req *wire.AppendReq, attempt Attempt, confirmed bool, rttMs, waitMs uint64) {
	if !trace.NodeLog.On() {
		return
	}
	first, last := uint64(0), uint64(0)
	if n := len(req.Entries); n > 0 {
		first, last = req.Entries[0].Seq, req.Entries[n-1].Seq
	}
	outcome := "refused"
	if confirmed {
		outcome = "confirmed"
	} else if attempt.Kind != AttemptAnswered {
		outcome = attempt.Kind.String()
	}
	trace.NodeLog.Event(context.Background(), "nodelog.lane.settled", trace.Peer(member), slog.String("session", req.Leader),
		trace.Epoch(req.Epoch), slog.Uint64("first", first), slog.Uint64("last", last), slog.Int("entries", len(req.Entries)),
		slog.Uint64("truncate_to", req.TruncateTo), slog.String("attempt", attempt.Kind.String()), trace.Out(attempt.Resp),
		trace.Err(attempt.Err), trace.Outcome(outcome), slog.Uint64("rtt_ms", rttMs), slog.Uint64("lane_wait_ms", waitMs))
}
