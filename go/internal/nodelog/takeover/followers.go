package takeover

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http/httptrace"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/transport"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/wire"
)

const (
	connectLimit = 10 * time.Second
	answerLimit  = 60 * time.Second
	requestLimit = 10 * time.Minute
)

var (
	errNoConnection = errors.New("no connection to the follower in time")
	errNoAttempt    = errors.New("no connection was tried in time: the name lookup or this node is slow")
	errNoNode       = errors.New("what answers there is no node")
	errNotAsked     = errors.New("this node could not ask")
	errLate         = errors.New("the follower took the request and is late to answer")
	errNotThePlace  = errors.New("another node answers at the member's address")
)

type Poster interface {
	PostTo(ctx context.Context, to transport.Target, path string, body []byte, timeout time.Duration) (transport.Answer, error)
}

type PeerFollowers struct {
	Transport Poster `required:"fetches the copies the followers hold"`
}

func (p PeerFollowers) Seal(ctx context.Context, to transport.Target, request wire.SealReq) (wire.SealResp, bool, error) {
	var response wire.SealResp
	answer, err := p.post(ctx, to, transport.SealPath, request)
	if err != nil {
		if errors.Is(err, errNotThePlace) {
			return response, false, err
		}
		return response, transport.Answered(err) || errors.Is(err, errLate), err
	}
	if err := json.Unmarshal(answer, &response); err != nil {
		return response, true, fmt.Errorf("decode the seal answer of %s: %w", to.Node, err)
	}
	return response, true, nil
}

const askLimit = connectLimit

func (p PeerFollowers) Ask(ctx context.Context, to transport.Target) (there bool, err error) {
	ctx, cancel := context.WithCancel(transport.OnNewConnection(ctx))
	defer cancel()
	_, err = p.postWithin(ctx, askLimit, to, transport.TailPath, wire.TailReq{})
	there = !errors.Is(err, errNotThePlace) &&
		(err == nil || transport.Answered(err) || errors.Is(err, errLate) || errors.Is(err, errNoNode))
	if !there && !nobody(err) {
		err = fmt.Errorf("%w: %w", errNotAsked, err)
	}
	return there, err
}

func nobody(err error) bool {
	if name := (*net.DNSError)(nil); errors.As(err, &name) {
		return name.IsNotFound
	}
	for _, way := range []error{errNoConnection, errNotThePlace, syscall.ECONNREFUSED, syscall.ECONNRESET, syscall.EPIPE,
		syscall.EHOSTUNREACH, syscall.ETIMEDOUT, io.EOF, io.ErrUnexpectedEOF} {
		if errors.Is(err, way) {
			return true
		}
	}
	return false
}

func (p PeerFollowers) Tail(ctx context.Context, to transport.Target, request wire.TailReq) (wire.TailResp, error) {
	answer, err := p.post(ctx, to, transport.TailPath, request)
	if err != nil {
		return wire.TailResp{}, err
	}
	return wire.DecodeTailResp(answer)
}

func (p PeerFollowers) post(ctx context.Context, to transport.Target, path string, request any) ([]byte, error) {
	return p.postWithin(ctx, answerLimit, to, path, request)
}

func (p PeerFollowers) postWithin(ctx context.Context, answerLimit time.Duration, to transport.Target, path string, request any) ([]byte, error) {
	answer, err := p.postBounded(ctx, answerLimit, to, path, request)
	if by, notMe := transport.NotMe(err); notMe {
		return nil, fmt.Errorf("%w: asked for %s at %s (place %s), %s answered as place %s run %s: %w", errNotThePlace, to.Node, to.Addr,
			placeText(to.Place), by.Node, by.Names.Place, by.Names.Run, err)
	}
	return answer, err
}

func placeText(at place.ID) string {
	if at.IsZero() {
		return "any"
	}
	return at.String()
}

func (p PeerFollowers) postBounded(ctx context.Context, answerLimit time.Duration, to transport.Target, path string, request any) ([]byte, error) {
	node := to.Node
	body, err := json.Marshal(request)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var connecting, connected, heard atomic.Bool
	limit := time.AfterFunc(connectLimit, func() {
		switch {
		case connected.Load():
			cancel(errLate)
		case connecting.Load():
			cancel(errNoConnection)
		default:
			cancel(errNoAttempt)
		}
	})
	defer limit.Stop()
	answer, err := p.Transport.PostTo(httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		ConnectStart: func(string, string) { connecting.Store(true) },
		GotConn: func(httptrace.GotConnInfo) {
			connected.Store(true)
			limit.Reset(answerLimit)
		},
		GotFirstResponseByte: func() { heard.Store(true); limit.Stop() },
	}), to, path, body, requestLimit)
	if err == nil {
		return answer.Body, nil
	}
	switch cause := context.Cause(ctx); {
	case errors.Is(cause, errLate), errors.Is(cause, errNoConnection), errors.Is(cause, errNoAttempt):
		return nil, fmt.Errorf("%s: %w", node, cause)
	case connected.Load() && errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil:
		return nil, fmt.Errorf("%s: %w: %w", node, errLate, err)
	case heard.Load() && ctx.Err() == nil && !transport.Answered(err):
		return nil, fmt.Errorf("%w: %w", errNoNode, err)
	}
	return nil, err
}
