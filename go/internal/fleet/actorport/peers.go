package actorport

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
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

type Signer interface {
	SignedHeaders(method, pathAndQuery string, body []byte, target string) (http.Header, error)
}

type Peers struct {
	Signer    Signer                 `required:"signs the offer for the node it is meant for"`
	HTTP      *http.Client           `required:"sends the offer"`
	Authorize func(http.Header) bool `required:"adds the operator token, when the fleet has one"`
}

var _ actor.Peers = Peers{}

func (p Peers) Handoff(ctx context.Context, target core.AdoptedCell, request actor.HandoffRequest) (actor.HandoffAttempt, error) {
	body, err := json.Marshal(request)
	if err != nil {
		return nil, err
	}
	header, err := p.Signer.SignedHeaders(http.MethodPost, protocol.HandoffPath, body, target.Node)
	if err != nil {
		return nil, err
	}
	if p.Authorize != nil {
		p.Authorize(header)
	}
	header.Set("Content-Type", "application/json")
	sent, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+target.Addr+protocol.HandoffPath, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	sent.Header = header
	answer, err := p.HTTP.Do(sent)
	if err != nil {
		return nil, err
	}
	defer func() { _ = answer.Body.Close() }()
	text, err := io.ReadAll(io.LimitReader(answer.Body, maxHandoffAnswer))
	if err != nil {
		return nil, err
	}
	if err := peerauth.ValidateResponse(answer.Header); err != nil {
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.actorport.handoff.answer", trace.Peer(target.Node), trace.Cell(request.Cell),
				trace.Outcome("version_refused"), slog.Int("status", answer.StatusCode), trace.Err(err))
		}
		return nil, fmt.Errorf("handoff to %s: %w", target.Node, err)
	}
	response, err := decode.JSON[actor.HandoffResponse](text, decode.Open)
	if err == nil && (answer.StatusCode == http.StatusOK || answer.StatusCode == http.StatusConflict) {
		err = namesAnOwner(response)
	}
	if err != nil {
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.actorport.handoff.answer", trace.Peer(target.Node), trace.Cell(request.Cell),
				trace.Outcome("unreadable_as_refused"), slog.Int("status", answer.StatusCode), slog.Int("bytes", len(text)),
				trace.Out(text), trace.Err(err))
		}
		return actor.HandoffRefused{}, nil
	}
	return actor.ReadHandoffResponse(answer.StatusCode, response), nil
}

func namesAnOwner(response actor.HandoffResponse) error {
	if response.Node == "" || response.Addr == "" || response.Epoch == 0 {
		return fmt.Errorf("the answer names no owner: node %q, addr %q, epoch %d", response.Node, response.Addr, response.Epoch)
	}
	return nil
}
