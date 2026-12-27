package actorport

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/peerauth"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/decode"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/protocol"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const maxHandoffAnswer = 64 << 10

type Peers struct {
	Ask peerauth.Asker
}

var _ actor.Peers = Peers{}

func (p Peers) Handoff(ctx context.Context, target core.AdoptedCell, request actor.HandoffRequest) (actor.HandoffAttempt, error) {
	body, err := json.Marshal(request)
	if err != nil {
		return nil, err
	}
	refused := func(why string, status int, err error) (actor.HandoffAttempt, error) {
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.actorport.handoff.answer", trace.Peer(target.Node), trace.Cell(request.Cell),
				trace.Outcome(why), slog.Int("status", status), trace.Err(err))
		}
		return actor.HandoffRefused{}, nil
	}
	served, err := p.Ask.Ask(ctx, peerauth.Target{Node: target.Node, Addr: target.Addr}, protocol.HandoffPath, body, maxHandoffAnswer)
	if other := (*peerauth.NotServed)(nil); errors.As(err, &other) {
		return refused("not_its_answer_as_refused", other.Status, err)
	}
	if err != nil {
		return nil, fmt.Errorf("handoff to %s: %w", target.Node, err)
	}
	response, err := decode.JSON[actor.HandoffResponse](served.Body, decode.Open)
	if err == nil && (served.Status == http.StatusOK || served.Status == http.StatusConflict) {
		err = namesAnOwner(response)
	}
	if err != nil {
		return refused("unreadable_as_refused", served.Status, err)
	}
	return actor.ReadHandoffResponse(served.Status, response), nil
}

func namesAnOwner(response actor.HandoffResponse) error {
	if response.Node == "" || response.Addr == "" || response.Epoch == 0 {
		return fmt.Errorf("the answer names no owner: node %q, addr %q, epoch %d", response.Node, response.Addr, response.Epoch)
	}
	return nil
}
