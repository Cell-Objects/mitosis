package conn

import (
	"fmt"

	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
)

type Outcome[In any] interface {
	isOutcome(In)
}

type Answered[In any] struct{ Reply In }

type Refused[In any] struct {
	Reply In
	Err   *PeerError
}

type Failed[In any] struct {
	Reply In
	Err   *PeerError
}

type Unknown[In any] struct {
	Cause error
	Sent  bool
}

func (Answered[In]) isOutcome(In) {}
func (Refused[In]) isOutcome(In)  {}
func (Failed[In]) isOutcome(In)   {}
func (Unknown[In]) isOutcome(In)  {}

func ReplyOf[In any](o Outcome[In]) (In, error) {
	switch o := o.(type) {
	case Answered[In]:
		return o.Reply, nil
	case Refused[In]:
		return *new(In), o.Err
	case Failed[In]:
		return *new(In), o.Err
	case Unknown[In]:
		return *new(In), o.Cause
	}
	return *new(In), errNoOutcome
}

func ErrOf[In any](o Outcome[In]) error {
	_, err := ReplyOf(o)
	return err
}

func SaidOf[In any](o Outcome[In]) (reply In, err error) {
	switch o := o.(type) {
	case Answered[In]:
		return o.Reply, nil
	case Refused[In]:
		return o.Reply, nil
	case Failed[In]:
		return o.Reply, nil
	case Unknown[In]:
		return *new(In), o.Cause
	}
	return *new(In), errNoOutcome
}

func typed[T message](m message) T {
	t, ok := m.(T)
	if !ok {
		panic(fmt.Sprintf("conn: a %T in the place of a %T", m, t))
	}
	return t
}

func conclude[In message](m message, err error) Outcome[In] {
	if err != nil {
		return Unknown[In]{Cause: err, Sent: true}
	}
	reply := typed[In](m)
	failure := replyError(m)
	if failure == nil {
		return Answered[In]{Reply: reply}
	}
	peer := &PeerError{Kind: failure.GetKind(), Message: failure.GetMessage()}
	if wire.NotAdmitted(peer.Kind) && !sampled(m) {
		return Refused[In]{Reply: reply, Err: peer}
	}
	return Failed[In]{Reply: reply, Err: peer}
}

const errorField protoreflect.FieldNumber = 1

func payload(m message) protoreflect.Message {
	r := m.ProtoReflect()
	f := r.WhichOneof(r.Descriptor().Oneofs().ByName("msg"))
	if f == nil {
		return nil
	}
	return r.Get(f).Message()
}

func replyError(m message) *wire.Error {
	reply := payload(m)
	if reply == nil {
		return nil
	}
	f := reply.Descriptor().Fields().ByNumber(errorField)
	if f == nil || !reply.Has(f) {
		return nil
	}
	e, _ := reply.Get(f).Message().Interface().(*wire.Error)
	return e
}

func sampled(m message) bool {
	reply := payload(m)
	if reply == nil {
		return false
	}
	f := reply.Descriptor().Fields().ByName("positions")
	return f != nil && reply.Has(f)
}

func (c *core) refusal(m message, kind wire.ErrorKind, text string) message {
	out := c.newOut()
	r := out.ProtoReflect()
	f := r.Descriptor().Fields().ByNumber(protoreflect.FieldNumber(kindOf(m)))
	reply := r.NewField(f)
	failure := &wire.Error{Kind: kind, Message: text}
	reply.Message().Set(reply.Message().Descriptor().Fields().ByNumber(errorField), protoreflect.ValueOfMessage(failure.ProtoReflect()))
	r.Set(f, reply)
	return out
}
