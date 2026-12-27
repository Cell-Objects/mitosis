package peerauth

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
)

type Asker struct {
	Auth      *Auth                  `required:"signs the question for the node it is meant for, and checks the answer"`
	Carrier   http.RoundTripper      `required:"carries the question"`
	Authorize func(http.Header) bool `required:"adds the operator token, when the fleet has one"`
	Timeout   time.Duration
}

type Target struct {
	Node, Addr string
	Names      place.Names
}

type NotServed struct {
	Target Target
	Status int
	Says   Answer
}

func (e *NotServed) Error() string {
	switch by := e.Says.(type) {
	case NotMe:
		return fmt.Sprintf("at %s is node %s, %s, and not %s, %s", e.Target.Addr, by.Node, by.Names, e.Target.Node, e.Target.Names)
	case Replayed:
		return fmt.Sprintf("%s took the question for one it has seen", e.Target.Node)
	case Served, Unsigned:
	}
	return fmt.Sprintf("the answer at %s is not signed by %s: %d %s", e.Target.Addr, e.Target.Node, e.Status, Words(e.Says))
}

func (a Asker) Ask(ctx context.Context, to Target, pathAndQuery string, body []byte, limit int64) (Served, error) {
	if a.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, a.Timeout)
		defer cancel()
	}
	response, signed, err := a.send(ctx, to, pathAndQuery, body)
	if err != nil {
		return Served{}, err
	}
	return a.read(to, pathAndQuery, signed, response, limit)
}

func (a Asker) AskStream(ctx context.Context, to Target, pathAndQuery string, body []byte) (Served, io.ReadCloser, error) {
	response, signed, err := a.send(ctx, to, pathAndQuery, body)
	if err != nil {
		return Served{}, nil, err
	}
	if served, ok := a.Auth.ReadHead(signed, http.MethodPost, pathAndQuery, response).(Served); ok {
		return served, response.Body, nil
	}
	served, err := a.read(to, pathAndQuery, signed, response, math.MaxInt64-1)
	return served, io.NopCloser(bytes.NewReader(served.Body)), err
}

func (a Asker) send(ctx context.Context, to Target, pathAndQuery string, body []byte) (response *http.Response, signed http.Header, err error) {
	if signed, err = a.Auth.SignedHeaders(http.MethodPost, pathAndQuery, body, to.Node); err == nil {
		err = a.Auth.SignNames(signed, to.Names)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("sign the question to %s: %w", to.Node, err)
	}
	a.Authorize(signed)
	if len(body) > 0 {
		signed.Set("Content-Type", "application/json")
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+to.Addr+pathAndQuery, bytes.NewReader(body))
	if err != nil {
		return nil, nil, err
	}
	if request.URL.RequestURI() != pathAndQuery {
		return nil, nil, errors.New("the path does not travel as it is signed: " + pathAndQuery)
	}
	request.Header = signed
	if response, err = a.Carrier.RoundTrip(request); err != nil {
		return nil, nil, err
	}
	if err := ValidateResponse(response.Header); err != nil {
		_ = response.Body.Close()
		return nil, nil, err
	}
	return response, signed, nil
}

func (a Asker) read(to Target, pathAndQuery string, signed http.Header, response *http.Response, limit int64) (Served, error) {
	defer func() { _ = response.Body.Close() }()
	answer, err := a.Auth.ReadAnswer(signed, http.MethodPost, pathAndQuery, response, limit)
	if err != nil {
		return Served{}, err
	}
	served, ok := answer.(Served)
	if !ok {
		return Served{}, &NotServed{Target: to, Status: response.StatusCode, Says: answer}
	}
	return served, nil
}
