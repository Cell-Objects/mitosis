package client

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/egress/dial"
)

type Error struct {
	Text string
	Err  error
}

func (e *Error) Error() string { return e.Text }
func (e *Error) Unwrap() error { return e.Err }

var ErrClosed = errors.New("socket is closed")

var ErrSecure error = &Error{Text: "Cannot startTls on a TLS socket."}

var errTimeout = fmt.Errorf("no connection in time: %w", context.DeadlineExceeded)

func worded(what string, err error) *Error {
	text := dial.ErrorText(err)
	var op *net.OpError
	if errors.As(err, &op) && (op.Source != nil || op.Addr != nil) {
		text = strings.ReplaceAll(text, op.Error(), op.Err.Error())
	}
	return &Error{Text: what + " failed: " + text, Err: err}
}
