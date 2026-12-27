package host

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/facets/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/facets/streams"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/replicator"
)

type Facets interface {
	Open(ctx context.Context, room string, epoch uint64, parent string, number place.Number) (path, facet string, err error)
	Prove(ctx context.Context, room string, epoch uint64, facet string) error
	Delete(room string, epoch uint64, parent string, numbers []place.Number) error
	List(ctx context.Context, room string, epoch uint64, parent string) ([]place.Number, error)
	FirstTime(room string, epoch uint64, what string) bool
}

var _ Facets = (*streams.Streams)(nil)

type Options struct {
	Of       func(room string) (Facets, error) `required:"finds the facets of the engine that a room runs on"`
	RunOver  func(room string, epoch uint64)   `required:"ends the run of a room of which nothing can be proven any more"`
	Deadline time.Duration
	Log      *slog.Logger
}

func Register(host *cellhost.Host, o Options) {
	h := newHandler(o)
	host.HandleRequests(cellhost.KindFacet, cellhost.RequestFunc(func(ctx context.Context, r *cellhost.Request) {
		reply := h.answer(ctx, r.Cell(), r.Epoch(), r.Message.GetFacet())
		_ = r.Reply(&wire.ToEngine{Msg: &wire.ToEngine_FacetReply{FacetReply: reply}})
	}))
}

type handler struct {
	Options
	slow error
}

func newHandler(o Options) *handler {
	parts.Must(o)
	if o.Log == nil {
		o.Log = slog.Default()
	}
	return &handler{o, fmt.Errorf("it took longer than %s", o.Deadline)}
}

func (h *handler) answer(ctx context.Context, room string, epoch uint64, m *wire.Facet) *wire.FacetReply {
	timed, cancel := context.WithTimeoutCause(ctx, h.Deadline, h.slow)
	defer cancel()
	op := operationOf(m)
	reply, err := h.ask(timed, room, epoch, m)
	if err == nil {
		return reply
	}
	if ctx.Err() != nil {
		return refusal(wire.ErrorKind_ERROR_KIND_DISCONNECTED, "the engine is gone")
	}
	if errors.Is(err, replicator.ErrProofLost) || errors.Is(err, replicator.ErrNotOurs) {
		h.warn(room, epoch, "over", "nothing of a room can be proven any more, says one of its facets; the run of the room ends",
			"event", "facet_run_over", "op", op.name, logline.Error(err))
		h.RunOver(room, epoch)
	}
	for _, known := range words {
		if errors.Is(err, known.says) {
			h.Log.Debug("refused a facet request", "event", "facet_request_refused", "room", room, "epoch", epoch, "op", op.name, logline.Error(err))
			return refusal(known.kind, known.says.Error())
		}
	}
	what := op.name
	if timed.Err() != nil {
		what += " in time"
	}
	h.warn(room, epoch, what, "a facet request failed; the log has only the first one of its kind in this run of the room",
		"event", "facet_request_failed", "op", op.name, logline.Error(err))
	if timed.Err() != nil {
		return refusal(op.kind, h.slow.Error())
	}
	return refusal(op.kind, op.failed)
}

func (h *handler) warn(room string, epoch uint64, what, message string, more ...any) {
	if facets, err := h.Of(room); err != nil || facets.FirstTime(room, epoch, what) {
		h.Log.Warn(message, append([]any{"room", room, "epoch", epoch}, more...)...)
	}
}

type operation struct {
	name, failed string
	kind         wire.ErrorKind
}

var (
	opening  = operation{"open", "the node could not open it", wire.ErrorKind_ERROR_KIND_RESTORE_FAILED}
	proving  = operation{"prove", "its saves could not be proven", wire.ErrorKind_ERROR_KIND_DURABILITY_UNPROVEN}
	deleting = operation{"delete", "the node could not delete it", wire.ErrorKind_ERROR_KIND_INTERNAL}
	listing  = operation{"list", "the node could not list them", wire.ErrorKind_ERROR_KIND_UPSTREAM}
	unknown  = operation{"unknown", "this node does not know what is asked about a facet", wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT}
)

var words = []struct {
	says error
	kind wire.ErrorKind
}{
	{replicator.ErrProofLost, wire.ErrorKind_ERROR_KIND_DURABILITY_UNPROVEN},
	{replicator.ErrNotOurs, wire.ErrorKind_ERROR_KIND_NOT_OWNER},
	{streams.ErrStopping, wire.ErrorKind_ERROR_KIND_SHUTTING_DOWN},
	{streams.ErrTooMany, wire.ErrorKind_ERROR_KIND_CAPACITY_EXHAUSTED},
	{streams.ErrServerFull, wire.ErrorKind_ERROR_KIND_CAPACITY_EXHAUSTED},
	{streams.ErrUsed, wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
	{streams.ErrNumber, wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
	{streams.ErrTooDeep, wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
	{streams.ErrParentDeleted, wire.ErrorKind_ERROR_KIND_NOT_FOUND},
	{streams.ErrParentShut, wire.ErrorKind_ERROR_KIND_NOT_FOUND},
	{streams.ErrShut, wire.ErrorKind_ERROR_KIND_NOT_FOUND},
}

func refusal(kind wire.ErrorKind, text string) *wire.FacetReply {
	return &wire.FacetReply{Error: &wire.Error{Kind: kind, Message: text}}
}

func operationOf(m *wire.Facet) operation {
	switch m.GetOp().(type) {
	case *wire.Facet_Open:
		return opening
	case *wire.Facet_Prove:
		return proving
	case *wire.Facet_Delete:
		return deleting
	case *wire.Facet_List:
		return listing
	default:
		return unknown
	}
}

func (h *handler) ask(ctx context.Context, room string, epoch uint64, m *wire.Facet) (*wire.FacetReply, error) {
	facets, err := h.Of(room)
	if err != nil {
		return nil, err
	}
	switch op := m.GetOp().(type) {
	case *wire.Facet_Open:
		numbers, err := numbersOf(op.Open.GetNumber())
		if err != nil {
			return nil, err
		}
		path, at, err := facets.Open(ctx, room, epoch, op.Open.GetParent(), numbers[0])
		return &wire.FacetReply{Path: path, Place: at}, err
	case *wire.Facet_Prove:
		return &wire.FacetReply{}, facets.Prove(ctx, room, epoch, op.Prove.GetPlace())
	case *wire.Facet_Delete:
		numbers, err := numbersOf(op.Delete.GetNumbers()...)
		if err != nil {
			return nil, err
		}
		return &wire.FacetReply{}, facets.Delete(room, epoch, op.Delete.GetParent(), numbers)
	case *wire.Facet_List:
		below, err := facets.List(ctx, room, epoch, op.List.GetParent())
		numbers := make([]string, len(below))
		for i, number := range below {
			numbers[i] = number.String()
		}
		return &wire.FacetReply{Numbers: numbers}, err
	default:
		return nil, errors.New(unknown.failed)
	}
}

func numbersOf(texts ...string) ([]place.Number, error) {
	numbers := make([]place.Number, len(texts))
	for i, text := range texts {
		number, err := place.ParseNumber(text)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", streams.ErrNumber, err)
		}
		numbers[i] = number
	}
	return numbers, nil
}
