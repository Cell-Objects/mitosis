package node

import (
	"context"
	"errors"
	"fmt"
	"time"
)

const authorityWait = 10 * time.Second

var errNoAuthority = errors.New("node authority was not established before wake scan")

func bootAuthorityWait(leaseTTLMs uint64) time.Duration {
	return authorityWait + time.Duration(leaseTTLMs)*time.Millisecond
}

func gainAuthority[E error](ctx context.Context, healthy func(context.Context) bool, wait time.Duration, abandon func(),
	blocked func() (E, bool)) error {
	err := awaitAuthority(ctx, healthy, wait)
	if err == nil {
		return nil
	}
	abandon()
	if holder, found := blocked(); found && errors.Is(err, errNoAuthority) {
		return fmt.Errorf("%w: %s", err, holder.Error())
	}
	return err
}

func awaitAuthority(ctx context.Context, healthy func(context.Context) bool, wait time.Duration) error {
	deadline := time.Now().Add(wait)
	for !healthy(ctx) {
		if time.Now().After(deadline) {
			return errNoAuthority
		}
		select {
		case <-ctx.Done():
			return stoppedBooting{cause: context.Cause(ctx), waiting: "the node's authority"}
		case <-time.After(5 * time.Millisecond):
		}
	}
	return nil
}
