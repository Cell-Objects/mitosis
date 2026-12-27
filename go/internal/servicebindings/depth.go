package servicebindings

import (
	"context"
	"fmt"

	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
)

const (
	deepest     = 32
	mostBeneath = 1000
	mostAtOnce  = 256
)

func nest(ctx context.Context) (called context.Context, done func(), err error) {
	from := cellhost.ChainOf(ctx)
	next := from
	next.Depth++
	if from.Depth == 0 {
		next.Beneath = new(cellhost.PerMinute)
	} else if from.Depth >= deepest {
		return nil, nil, limited("Subrequest depth limit exceeded. This request recursed through Workers too many times.")
	} else if from.Beneath.Add() > mostBeneath {
		return nil, nil, limited(fmt.Sprintf("Too many calls to other Workers beneath one call (limit %d a minute).", mostBeneath))
	}
	if from.Running.Add(1) > mostAtOnce {
		from.Running.Add(-1)
		return nil, nil, limited(fmt.Sprintf("Too many calls to other Workers at once beneath one request (limit %d).", mostAtOnce))
	}
	return cellhost.WithChain(ctx, next), func() { from.Running.Add(-1) }, nil
}

func limited(message string) error {
	return &Error{Kind: wire.ErrorKind_ERROR_KIND_SUBREQUEST_LIMIT, Message: message}
}
