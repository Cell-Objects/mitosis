package enginehost

import (
	"context"
	"errors"

	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
)

func (i *Instance) SetShedding(ctx context.Context, shedding bool) error {
	return conn.ErrOf(i.Node.Ask(ctx, &wire.ToEngine{Msg: &wire.ToEngine_SetShedding{SetShedding: &wire.SetShedding{Shedding: shedding}}}))
}

func (i *Instance) SetFleetClock(ctx context.Context, clock *wire.SetFleetClock) error {
	return conn.ErrOf(i.Node.Ask(ctx, &wire.ToEngine{Msg: &wire.ToEngine_SetFleetClock{SetFleetClock: clock}}))
}

func (i *Instance) Trim(ctx context.Context) (*wire.EngineMem, error) {
	reply, err := conn.ReplyOf(i.Node.Ask(ctx, &wire.ToEngine{Msg: &wire.ToEngine_Trim{Trim: &wire.Trim{}}}))
	if err != nil {
		return nil, err
	}
	mem := reply.GetTrimReply().GetMem()
	if mem == nil {
		return nil, errors.New("the engine answered Trim without its figures")
	}
	return mem, nil
}

func (i *Instance) Census(ctx context.Context) ([]*wire.PoolCensus, error) {
	reply, err := conn.ReplyOf(i.Node.Ask(ctx, &wire.ToEngine{Msg: &wire.ToEngine_Census{Census: &wire.Census{}}}))
	if err != nil {
		return nil, err
	}
	return reply.GetCensusReply().GetPools(), nil
}
