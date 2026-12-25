package actorport

import (
	"context"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/wake"
)

type Notes interface {
	Gate(ctx context.Context, cell string, atMs int64) error
	TidyDue(ctx context.Context, cell string)
}

type Wake struct {
	Notes Notes `required:"the alarm notes of this server run"`
}

var _ actor.Wake = Wake{}

func (w Wake) Cover(ctx context.Context, cell string, alarm wake.AlarmSnapshot) error {
	if at, armed := alarm.AtMs(); armed {
		if err := w.Notes.Gate(ctx, cell, at); err != nil {
			return err
		}
	}
	w.Notes.TidyDue(ctx, cell)
	return nil
}
