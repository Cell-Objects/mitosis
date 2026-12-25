package store

import (
	"context"
	"log/slog"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

type frameSummary struct {
	Epoch      uint64 `json:"epoch"`
	TruncateTo uint64 `json:"truncate_to"`
	Entries    int    `json:"entries"`
	First      uint64 `json:"first"`
	Last       uint64 `json:"last"`
	Bytes      int    `json:"bytes"`
}

func summarizeFrames(frames []wire.AppendReq) []frameSummary {
	out := make([]frameSummary, len(frames))
	for at, frame := range frames {
		out[at] = frameSummary{Epoch: frame.Epoch, TruncateTo: frame.TruncateTo, Entries: len(frame.Entries)}
		if n := len(frame.Entries); n > 0 {
			out[at].First, out[at].Last = frame.Entries[0].Seq, frame.Entries[n-1].Seq
		}
		for _, entry := range frame.Entries {
			out[at].Bytes += len(entry.Bytes)
		}
	}
	return out
}

func session(leader string) slog.Attr { return slog.String("session", leader) }

func traceStore(ctx context.Context, ev, leader string, epoch uint64, in, out any, err error, began time.Time, attrs ...slog.Attr) {
	outcome := "ok"
	if err != nil {
		outcome = "error"
	}
	attrs = append(attrs, session(leader), trace.Epoch(epoch), trace.In(in), trace.Out(out), trace.Err(err),
		trace.Dur(time.Since(began)), trace.Outcome(outcome))
	trace.NodeLog.Event(ctx, ev, attrs...)
}

func traceDecision(ctx context.Context, ev, leader string, epoch uint64, reason string, attrs ...slog.Attr) {
	if !trace.NodeLog.On() {
		return
	}
	attrs = append(attrs, session(leader), trace.Epoch(epoch), slog.String("reason", reason))
	trace.NodeLog.Event(ctx, ev, attrs...)
}

func tailSummary(resp wire.TailResp) map[string]any {
	out := map[string]any{"range": resp.Range, "entries": len(resp.Entries)}
	if n := len(resp.Entries); n > 0 {
		out["first"], out["last"] = resp.Entries[0].Seq, resp.Entries[n-1].Seq
	}
	return out
}
