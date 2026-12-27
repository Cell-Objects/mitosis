package fetch

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"

	"github.com/Cell-Objects/mitosis-go/go/internal/egress/gate"
	"github.com/Cell-Objects/mitosis-go/go/internal/egress/stream"
	"github.com/Cell-Objects/mitosis-go/go/internal/line"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/shown"
)

type Redirect int

const (
	Follow Redirect = iota
	Manual
	Fail
)

type Body struct {
	Bytes  []byte
	Stream stream.Source
}

type Budget struct {
	Limit, Remaining uint32
}

type Request struct {
	Tenant      string
	VisitorHost string
	Pass        *gate.Pass
	Method      string
	URL         string
	Header      http.Header
	Body        *Body
	Redirect    Redirect
	Budget      *Budget
}

type Response struct {
	Status    int
	Header    http.Header
	Body      *ResponseBody
	URL       string
	Redirects int
}

type Kind int

const (
	BadRequest Kind = iota
	Failed
	BadRedirect
	OverBudget
	Aborted
	BodyFailed
)

type Error struct {
	Kind Kind
	URL  *url.URL
	Err  error
}

func (e *Error) Unwrap() error { return e.Err }

func (e *Error) Error() string {
	var text string
	switch e.Kind {
	case BadRequest:
		text = "fetch: builder error"
	case Failed:
		text = "fetch: error sending request"
	case BadRedirect:
		text = "fetch: error following redirect"
	case OverBudget:
		return e.Err.Error()
	case Aborted:
		return "fetch: the request was aborted"
	case BodyFailed:
		return "response stream: error decoding response body"
	}
	if e.URL != nil {
		text += " for url (" + shown.Site(e.URL) + ")"
	}
	return text
}

var (
	ErrTimeout          = line.Cause("the origin was not reached in time", policyline.OwnLimit{Whose: policyline.Reach})
	ErrClosed           = errors.New("the fetch client is closed")
	ErrTruncated        = errors.New("the connection ended without a TLS close")
	errTooManyRedirects = errors.New("too many redirects")
	errSentAlready      = errors.New("the request was written on a connection that died before the answer; it is not sent again")
	errRedirectMode     = errors.New("fetch redirect mode is error")
)

func overBudget(limit uint32) error {
	return &Error{Kind: OverBudget, Err: fmt.Errorf("Worker exceeded subrequest limit of %d", limit)}
}
