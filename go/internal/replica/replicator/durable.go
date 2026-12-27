package replicator

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/durability"
)

var ErrNotProved = errors.New("ltx durability timed out")

func (r *Replicator) AwaitDurable(ctx context.Context, cell string, epoch, position uint64) (uint64, core.ProofSource, error) {
	ctx, span := callSpan(ctx, "await_durable", cell, epoch, func() any { return map[string]uint64{"position": position} })
	source, err := r.awaitTicket(ctx, cellKey{cell, epoch})
	endCall(span, func() any { return map[string]any{"position": position, "source": source} }, err)
	return position, source, err
}

func (r *Replicator) HandoffWait(ctx context.Context, cell string, epoch uint64) (core.ProofSource, error) {
	ctx, span := callSpan(ctx, "handoff_wait", cell, epoch, func() any { return nil })
	source, err := r.awaitTicket(ctx, cellKey{cell, epoch})
	endCall(span, func() any { return map[string]any{"source": source} }, err)
	return source, err
}

func (r *Replicator) HandoffGate(ctx context.Context, cell string, epoch uint64, revocable bool) error {
	source, err := r.HandoffWait(ctx, cell, epoch)
	if err != nil {
		return err
	}
	if revocable && source == core.ProofSourceBucket && !r.EpochReplicated(ctx, cell, epoch) {
		decided(ctx, "handoff_gate", cell, epoch, "nothing_replicated", func() any { return map[string]any{"source": source} })
		return errNothingReplicated(cellKey{cell, epoch})
	}
	decided(ctx, "handoff_gate", cell, epoch, "passed", func() any { return map[string]any{"source": source, "revocable": revocable} })
	return nil
}

func errNothingReplicated(key cellKey) error {
	return fmt.Errorf("no replica objects for %s; refusing to evict state the bucket cannot restore", key)
}

func (r *Replicator) awaitTicket(ctx context.Context, key cellKey) (core.ProofSource, error) {
	c := r.resident(key)
	if c == nil {
		return 0, fmt.Errorf("%s: %w", key, errNotResident)
	}
	wait := r.takeTicket(ctx, c)
	r.dirty.notify()
	r.dirtyShip.notify()
	return r.awaitProof(ctx, c, wait, nil)
}

func (r *Replicator) takeTicket(ctx context.Context, c *cell) durability.ProofWait {
	c.askForLines()
	ticket := c.reqSeq.Add(1)
	proofMark(ctx, c.key, ticket, "issued", "")
	return durability.ProofWait{StartedMs: r.clock.MonoMs(), Ticket: ticket, BudgetMs: r.config.DurabilityTimeoutMs}
}

func (r *Replicator) awaitProof(ctx context.Context, c *cell, wait durability.ProofWait, chain []*cell) (core.ProofSource, error) {
	key, ticket := c.key, wait.Ticket
	var timer *time.Timer
	for {
		ready := c.ready.wait()
		if r.isHalted() {
			return 0, fmt.Errorf("%s: %w", key, context.Cause(r.ctx))
		}
		shipped, synced := c.shippedSeq.Load(), c.syncedSeq.Load()
		if err := c.over(); err != nil {
			return 0, fmt.Errorf("%s: %w", key, err)
		}
		for _, needed := range chain {
			if err := needed.over(); err != nil {
				return 0, fmt.Errorf("%s: %w", needed.key, err)
			}
		}
		if covered := shipped; covered >= ticket {
			traceSatisfied(ctx, key, ticket, covered, core.ProofSourceFleet)
			return core.ProofSourceFleet, nil
		}
		if covered := synced; covered >= ticket {
			traceSatisfied(ctx, key, ticket, covered, core.ProofSourceBucket)
			return core.ProofSourceBucket, nil
		}
		deadline := durability.ProofDeadline(wait, durability.ProofProgress{
			NodeProofMs:      r.lastProofMs.Load(),
			CaptureSeq:       c.captureSeq.Load(),
			CaptureStartedMs: c.captureStart.Load(),
		})
		now := r.clock.MonoMs()
		if now >= deadline {
			return 0, fmt.Errorf("%s: %w", key, ErrNotProved)
		}
		left := milliseconds(deadline - now)
		if timer == nil {
			timer = time.NewTimer(left)
			defer timer.Stop()
		} else {
			timer.Reset(left)
		}
		select {
		case <-ready:
		case <-timer.C:
		case <-r.ctx.Done():
		case <-ctx.Done():
			return 0, context.Cause(ctx)
		}
	}
}

func (c *cell) over() error {
	switch {
	case c.deleted.Load():
		return errDeleted
	case c.runOver.Load():
		return errUnreadable
	}
	return nil
}

func milliseconds(ms uint64) time.Duration {
	return time.Duration(min(ms, uint64(1<<63-1)/uint64(time.Millisecond))) * time.Millisecond
}
