package requests

import "github.com/Cell-Objects/mitosis-go/go/internal/core"

type Request struct {
	Room  core.CellId
	Stage Stage
}

type Stage interface{ stage() }

type (
	Waiting struct{ For Want }

	Running struct{ As Work }

	Finished struct{ As Work }
)

func (Waiting) stage()  {}
func (Running) stage()  {}
func (Finished) stage() {}

type Want uint8

const (
	AnyPlace Want = iota
	PlaceHere
	OwnerOnly
)

func (w Want) String() string {
	switch w {
	case AnyPlace:
		return "any place"
	case PlaceHere:
		return "a place here"
	case OwnerOnly:
		return "a new owner only"
	}
	return "an unknown wish"
}

type Work uint8

const (
	Ordinary Work = iota
	SocketMessage
	GatePass
)

func (w Work) String() string {
	switch w {
	case Ordinary:
		return "a request"
	case SocketMessage:
		return "a WebSocket message"
	case GatePass:
		return "a gate pass"
	}
	return "unknown work"
}
