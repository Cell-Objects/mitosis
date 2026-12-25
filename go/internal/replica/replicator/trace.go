package replicator

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

func traceEngine(e Engine) Engine {
	if !trace.Replica.On() || e == nil {
		return e
	}
	return tracedEngine{e}
}

type tracedEngine struct{ Engine }

func engineCall[T any](ctx context.Context, name, cell string, epoch uint64, in any, fn func(context.Context) (T, error)) (T, error) {
	ctx, span := trace.Replica.Begin(ctx, "replica."+name, trace.Cell(cell), trace.Epoch(epoch), trace.In(in))
	out, err := fn(ctx)
	outcome := "ok"
	if err != nil {
		outcome = "error"
	}
	span.End(trace.Out(out), trace.Err(err), trace.Outcome(outcome))
	return out, err
}

func (t tracedEngine) OpenCapture(ctx context.Context, open OpenCapture) (Opened, error) {
	return engineCall(ctx, "open_capture", open.Cell, open.Epoch, open, func(ctx context.Context) (Opened, error) {
		return t.Engine.OpenCapture(ctx, open)
	})
}

func (t tracedEngine) Capture(ctx context.Context, cell string, epoch, seq uint64) (Captured, error) {
	return engineCall(ctx, "capture", cell, epoch, map[string]uint64{"tickets": seq}, func(ctx context.Context) (Captured, error) {
		return t.Engine.Capture(ctx, cell, epoch, seq)
	})
}

func (t tracedEngine) Checkpoint(ctx context.Context, cell string, epoch uint64, mode CheckpointMode) (CheckpointResult, error) {
	return engineCall(ctx, "checkpoint", cell, epoch, mode, func(ctx context.Context) (CheckpointResult, error) {
		return t.Engine.Checkpoint(ctx, cell, epoch, mode)
	})
}

func (t tracedEngine) Close(ctx context.Context, cell string, epoch uint64) (Closed, error) {
	return engineCall(ctx, "close_capture", cell, epoch, nil, func(ctx context.Context) (Closed, error) {
		return t.Engine.Close(ctx, cell, epoch)
	})
}

func (t tracedEngine) RegisterPaged(ctx context.Context, paged Paged) error {
	_, err := engineCall(ctx, "register_paged", "", 0, map[string]any{"vfs": paged.VFS, "path": paged.Path,
		"page_size": paged.PageSize, "commit": paged.Commit, "objects": len(paged.Objects)},
		func(ctx context.Context) (struct{}, error) { return struct{}{}, t.Engine.RegisterPaged(ctx, paged) })
	return err
}

func (t tracedEngine) UnregisterPaged(ctx context.Context, vfs string) error {
	_, err := engineCall(ctx, "unregister_paged", "", 0, map[string]string{"vfs": vfs},
		func(ctx context.Context) (struct{}, error) { return struct{}{}, t.Engine.UnregisterPaged(ctx, vfs) })
	return err
}

func (c *cell) marks() map[string]uint64 {
	return map[string]uint64{
		"tickets": c.reqSeq.Load(), "synced_tickets": c.syncedSeq.Load(), "uploaded_txid": c.uploadedTXID.Load(),
		"durable_txid": c.durableTXID.Load(), "shipped_txid": c.shippedTXID.Load(),
	}
}

func (r *Replicator) tracedSync(ctx context.Context, c *cell) error {
	if !trace.Replica.On() {
		return r.syncCell(ctx, c)
	}
	ctx, span := trace.Replica.Begin(ctx, "replica.sync", trace.Cell(c.key.cell), trace.Epoch(c.key.epoch), trace.In(c.marks()))
	err := r.syncCell(ctx, c)
	span.End(trace.Out(c.marks()), trace.Err(err), trace.Outcome(map[bool]string{true: "ok", false: "error"}[err == nil]))
	return err
}

func (r *Replicator) tracedCompact(work compactionWork) (compactionOutcome, time.Duration) {
	if !trace.Replica.On() {
		return r.compactCell(work)
	}
	began := time.Now()
	outcome, again := r.compactCell(work)
	trace.Replica.Event(context.Background(), "replica.compact", trace.Cell(work.cell.key.cell), trace.Epoch(work.cell.key.epoch),
		slog.String("trigger", work.trigger), trace.Outcome(string(outcome)), slog.Duration("again_ms", again), trace.Dur(time.Since(began)))
	return outcome, again
}

func traceShipper(s Shipper) Shipper {
	if !trace.NodeLog.On() || s == nil {
		return s
	}
	return tracedShipper{s}
}

type tracedShipper struct{ Shipper }

type shippedBatch struct {
	Entries int
	Bytes   int
	Cells   map[string]string
}

func (t tracedShipper) Ship(epoch uint64, batch []ShipEntry, covered uint64) Round {
	summary := shippedBatch{Entries: len(batch), Cells: map[string]string{}}
	for _, e := range batch {
		summary.Bytes += len(e.Bytes)
		summary.Cells[e.Cell] = fmtRange(summary.Cells[e.Cell], e.Epoch, e.TXID)
	}
	round := t.Shipper.Ship(epoch, batch, covered)
	trace.NodeLog.Event(context.Background(), "nodelog.append", slog.Uint64("log_epoch", epoch), slog.Uint64("covered", covered), trace.In(summary))
	if round == nil {
		return nil
	}
	return &tracedRound{Round: round, epoch: epoch, began: time.Now()}
}

func fmtRange(was string, epoch, txid uint64) string {
	if was == "" {
		return uitoa(epoch) + ":" + uitoa(txid)
	}
	if i := lastDash(was); i >= 0 {
		was = was[:i]
	}
	return was + "-" + uitoa(txid)
}

func lastDash(s string) int {
	for i := len(s) - 1; i >= 0; i-- {
		if s[i] == '-' {
			return i
		}
	}
	return -1
}

func uitoa(n uint64) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

type tracedRound struct {
	Round
	epoch uint64
	began time.Time
}

func (t *tracedRound) LastSeq() (uint64, bool) {
	seq, ok := t.Round.LastSeq()
	outcome := "acked"
	if !ok {
		outcome = "failed"
	}
	trace.NodeLog.Event(context.Background(), "nodelog.ack", slog.Uint64("log_epoch", t.epoch), slog.Uint64("last_seq", seq),
		trace.Outcome(outcome), trace.Dur(time.Since(t.began)))
	return seq, ok
}

func callSpan(ctx context.Context, name, cell string, epoch uint64, in func() any) (context.Context, *trace.Span) {
	if !trace.Replica.On() {
		return ctx, nil
	}
	return trace.Replica.Begin(ctx, "replica."+name, trace.Cell(cell), trace.Epoch(epoch), trace.In(in()))
}

func endCall(span *trace.Span, out func() any, err error) {
	if span == nil {
		return
	}
	outcome := "ok"
	if err != nil {
		outcome = "error"
	}
	span.End(trace.Out(out()), trace.Err(err), trace.Outcome(outcome))
}

func decided(ctx context.Context, name, cell string, epoch uint64, reason string, values func() any) {
	if !trace.Replica.On() {
		return
	}
	trace.Replica.Event(ctx, "replica."+name, trace.Cell(cell), trace.Epoch(epoch), slog.String("reason", reason), trace.In(values()))
}

func proofMark(ctx context.Context, key cellKey, ticket uint64, phase, source string) {
	if trace.Replica.Asked() {
		trace.Replica.Event(ctx, "replica.proof."+phase, trace.Cell(key.cell), trace.Epoch(key.epoch), slog.Uint64("ticket", ticket), slog.String("source", source))
	}
}

func traceSatisfied(ctx context.Context, key cellKey, ticket, covered uint64, source core.ProofSource) {
	if trace.Replica.Asked() {
		trace.Replica.Event(ctx, "replica.proof.satisfied", trace.Cell(key.cell), trace.Epoch(key.epoch),
			slog.Uint64("ticket", ticket), slog.Uint64("covered", covered), slog.String("source", source.String()))
	}
}

func traceFleetProof(ctx context.Context, logEpoch, last uint64, credits []credit) {
	if !trace.Replica.Asked() || !trace.NodeLog.Asked() {
		return
	}
	for _, credit := range credits {
		key := credit.cell.key
		trace.Replica.Event(ctx, "replica.proof.round", trace.Cell(key.cell), trace.Epoch(key.epoch),
			slog.Uint64("ticket", credit.sample.tickets), slog.Uint64("log_epoch", logEpoch), slog.Uint64("last_seq", last))
	}
}

func beginProofStage(ctx context.Context, c *cell, ticket uint64, after *atomic.Uint64) (context.Context, *trace.Span) {
	if !trace.Replica.Asked() {
		return ctx, nil
	}
	source := "bucket_direct"
	switch after {
	case &c.submittedTXID:
		source = "fleet"
	case &c.durableTXID:
		source = "bucket_bundle"
	}
	return trace.Replica.Begin(ctx, "replica.proof.stage", trace.Cell(c.key.cell), trace.Epoch(c.key.epoch), slog.Uint64("ticket", ticket), slog.String("source", source))
}
