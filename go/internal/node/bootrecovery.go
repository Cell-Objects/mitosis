package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/leases"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
)

const (
	recoveryAttempts     = 4
	recoveryAttemptBound = 15 * time.Minute
)

var errRecoveryTimedOut = errors.New("predecessor recovery timed out")

type stoppedBooting struct {
	cause   error
	waiting string
}

func (e stoppedBooting) Error() string {
	if e.waiting != "" {
		return "stopped while waiting for " + e.waiting + ": " + e.cause.Error()
	}
	return "stopped while recovering the predecessor's node log: " + e.cause.Error()
}
func (e stoppedBooting) Unwrap() error        { return e.cause }
func (e stoppedBooting) Is(target error) bool { return target == ErrStoppedWaiting }

type ladder struct {
	recover func(ctx context.Context) error
	ttl     time.Duration
	bound   time.Duration
	stderr  io.Writer
}

func (l ladder) run(ctx context.Context) error {
	backoff := max(l.ttl, time.Second)
	bound := l.bound
	if bound == 0 {
		bound = recoveryAttemptBound
	}
	var err error
	for attempt := 1; ; attempt++ {
		attemptCtx, cancel := context.WithTimeout(ctx, bound)
		err = l.recover(attemptCtx)
		timedOut := errors.Is(attemptCtx.Err(), context.DeadlineExceeded)
		cancel()
		if ctx.Err() != nil {
			return stoppedBooting{cause: context.Cause(ctx)}
		}
		if err == nil {
			return nil
		}
		if timedOut {
			err = errRecoveryTimedOut
		}
		if attempt == recoveryAttempts {
			break
		}
		_, _ = fmt.Fprintf(l.stderr, "cellobjects predecessor recovery attempt %d failed: %v\n", attempt, err)
		if err := sleepUntil(ctx, time.Now().Add(backoff*time.Duration(attempt))); err != nil {
			return stoppedBooting{cause: err}
		}
	}
	return fmt.Errorf("refusing to install a lease over an unrecovered predecessor log: %w", err)
}

func sleepUntil(ctx context.Context, at time.Time) error {
	wait := time.Until(at)
	if wait <= 0 {
		return nil
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-timer.C:
		return nil
	}
}

func (c *cells) recoverPredecessor(ctx context.Context, stderr io.Writer) error {
	ttl := time.Duration(c.leaseTTLMs) * time.Millisecond
	if err := c.fleet.lease.AwaitOwnName(ctx, bootAuthorityWait(c.leaseTTLMs), max(ttl/3, 100*time.Millisecond)); err != nil {
		switch blocked, found := c.fleet.lease.Blocked(); {
		case ctx.Err() != nil:
			return stoppedBooting{cause: context.Cause(ctx)}
		case errors.Is(err, leases.ErrNameHeld) && found:
			return fmt.Errorf("%w: %s", errNoAuthority, blocked.Error())
		}
		return err
	}
	if err := c.fleet.lease.Return(ctx, c.names, c.addr); err != nil && ctx.Err() == nil {
		c.log.Warn("this node could not write where it is into its old lease: until its first lease write, a recovery that "+
			"needs its fragments asks its old address", "event", "lease_returning_unwritten", "addr", c.addr, logline.Error(err))
	}
	recoverer := c.nodeLog.recoverer
	if err := (ladder{recover: recoverer.RecoverSelf, ttl: ttl, stderr: stderr}).run(ctx); err != nil {
		return err
	}
	return c.nodeLog.start()
}
