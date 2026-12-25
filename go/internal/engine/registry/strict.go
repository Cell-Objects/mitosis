package registry

import (
	"fmt"
	"strings"
	"sync"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
)

type Reason uint8

const (
	UnknownField Reason = iota + 1
	UndeclaredEnum
	UnsetOneof
	MissingField
	Malformed
	WrongPlace
)

const Reasons = int(WrongPlace) + 1

func (r Reason) String() string {
	switch r {
	case UnknownField:
		return "unknown_field"
	case UndeclaredEnum:
		return "undeclared_enum"
	case UnsetOneof:
		return "unset_oneof"
	case MissingField:
		return "missing_field"
	case Malformed:
		return "malformed"
	case WrongPlace:
		return "wrong_place"
	}
	return fmt.Sprintf("reason_%d", uint8(r))
}

type Problem struct {
	Reason Reason
	Field  string
}

func (p *Problem) Error() string {
	switch p.Reason {
	case UnknownField:
		return p.Field + " has a field this build does not know"
	case UndeclaredEnum:
		return p.Field + " has a value that its enum does not declare"
	case UnsetOneof, MissingField:
		return p.Field + " is unset"
	case Malformed:
		return p.Field + " is malformed"
	case WrongPlace:
		return p.Field + " does not belong here"
	}
	return p.Field + " is not valid"
}

var optionalOneofs = map[protoreflect.FullName]string{
	"cellobjects.engine.v1.FromEngine.msg": "conn refuses an envelope without a known message itself",
}

var required = map[protoreflect.FullName]string{
	"cellobjects.engine.v1.Error.kind":                "an error says what it is, or it reads as none of the cases",
	"cellobjects.engine.v1.Ticket.channel":            "the gate decides by it",
	"cellobjects.engine.v1.HoldOutput.ticket":         "there is nothing else to hold",
	"cellobjects.engine.v1.Fetch.redirect":            "unset would follow redirects",
	"cellobjects.engine.v1.KvBlob.mode":               "it is what to do",
	"cellobjects.engine.v1.R2Op.bucket":               "every operation is on a bucket",
	"cellobjects.engine.v1.R2Put.body":                "unset would store an empty object",
	"cellobjects.engine.v1.R2MultipartPart.body":      "unset would store an empty part",
	"cellobjects.engine.v1.QueueMessage.content_type": "the consumer decodes by it",
	"cellobjects.engine.v1.AlarmMoved.alarm":          "unset would clear the alarm the node knows",
	"cellobjects.engine.v1.ArmWake.alarm":             "there is nothing else to arm",
	"cellobjects.engine.v1.ConsoleRecord.level":       "every engine of this tree sets one",
	"cellobjects.engine.v1.CpuLimitHit.kind":          "the node counts by it",
	"cellobjects.engine.v1.FetchCellReply.response":   "a success without a response would be an empty 0 answer",
	"cellobjects.engine.v1.FetchWorkerReply.response": "as of FetchCellReply",
	"cellobjects.engine.v1.RpcCellReply.data":         "unset would be an empty value",
	"cellobjects.engine.v1.TrimReply.mem":             "it is the answer",
}

type rule struct {
	known       bool
	packed      bool
	wire        protowire.Type
	sub         *rules
	enum        map[int32]bool
	oneof, need uint64
	name        string
}

type rules struct {
	name   string
	fields []rule
	needs  uint64
	names  []need
	error  protowire.Number
}

type need struct {
	name   string
	reason Reason
}

var fromEngine = sync.OnceValue(func() *rules {
	return compile((&wire.FromEngine{}).ProtoReflect().Descriptor(), map[protoreflect.FullName]*rules{})
})

func compile(d protoreflect.MessageDescriptor, seen map[protoreflect.FullName]*rules) *rules {
	if m := seen[d.FullName()]; m != nil {
		return m
	}
	m := &rules{name: string(d.Name())}
	seen[d.FullName()] = m
	require := func(name protoreflect.Name, reason Reason) uint64 {
		bit := uint64(1) << len(m.names)
		m.names = append(m.names, need{string(name), reason})
		m.needs |= bit
		return bit
	}
	oneofs := map[protoreflect.FullName]uint64{}
	for i := range d.Oneofs().Len() {
		if o := d.Oneofs().Get(i); !o.IsSynthetic() && optionalOneofs[o.FullName()] == "" {
			oneofs[o.FullName()] = require(o.Name(), UnsetOneof)
		}
	}
	for i := range d.Fields().Len() {
		f := d.Fields().Get(i)
		r := rule{known: true, name: string(f.Name()), wire: wireType(f.Kind())}
		r.packed = f.IsList() && r.wire != protowire.BytesType
		if f.Message() != nil {
			r.sub = compile(f.Message(), seen)
		}
		if f.Enum() != nil {
			r.enum = map[int32]bool{}
			for j := range f.Enum().Values().Len() {
				r.enum[int32(f.Enum().Values().Get(j).Number())] = true
			}
		}
		if o := f.ContainingOneof(); o != nil {
			r.oneof = oneofs[o.FullName()]
		}
		if required[f.FullName()] != "" {
			r.need = require(f.Name(), MissingField)
		}
		if f.Name() == "error" && f.Message() != nil && f.Message().Name() == "Error" {
			m.error = f.Number()
		}
		for len(m.fields) <= int(f.Number()) {
			m.fields = append(m.fields, rule{})
		}
		m.fields[f.Number()] = r
	}
	return m
}

func wireType(k protoreflect.Kind) protowire.Type {
	switch k {
	case protoreflect.Fixed64Kind, protoreflect.Sfixed64Kind, protoreflect.DoubleKind:
		return protowire.Fixed64Type
	case protoreflect.Fixed32Kind, protoreflect.Sfixed32Kind, protoreflect.FloatKind:
		return protowire.Fixed32Type
	case protoreflect.StringKind, protoreflect.BytesKind, protoreflect.MessageKind:
		return protowire.BytesType
	case protoreflect.GroupKind:
		return protowire.StartGroupType
	case protoreflect.BoolKind, protoreflect.EnumKind, protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Uint32Kind,
		protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Uint64Kind:
	}
	return protowire.VarintType
}

func Valid(envelope []byte) *Problem {
	p := fromEngine().check(envelope)
	if p != nil {
		p.Field = strings.TrimSuffix(strings.TrimPrefix(p.Field, "."), ".")
		if p.Field == "" {
			p.Field = "the envelope"
		}
	}
	return p
}

func (m *rules) check(b []byte) *Problem {
	var met uint64
	failed := false
	for len(b) > 0 {
		number, kind, n := protowire.ConsumeTag(b)
		if n < 0 {
			return &Problem{Reason: Malformed}
		}
		b = b[n:]
		if int(number) >= len(m.fields) || !m.fields[number].known {
			return &Problem{Reason: UnknownField}
		}
		f := &m.fields[number]
		if kind != f.wire && !(f.packed && kind == protowire.BytesType) {
			return &Problem{Reason: Malformed, Field: f.name}
		}
		set := true
		switch kind {
		case protowire.VarintType:
			v, size := protowire.ConsumeVarint(b)
			if size < 0 {
				return &Problem{Reason: Malformed, Field: f.name}
			}
			if f.enum != nil && !f.enum[int32(v)] {
				return &Problem{Reason: UndeclaredEnum, Field: f.name}
			}
			set, n = v != 0, size
		case protowire.BytesType:
			v, size := protowire.ConsumeBytes(b)
			if size < 0 {
				return &Problem{Reason: Malformed, Field: f.name}
			}
			if f.sub != nil {
				if p := f.sub.check(v); p != nil {
					p.Field = f.name + "." + p.Field
					return p
				}
			}
			set, n = f.sub != nil || len(v) > 0, size
		default:
			if n = protowire.ConsumeFieldValue(number, kind, b); n < 0 {
				return &Problem{Reason: Malformed, Field: f.name}
			}
		}
		b = b[n:]
		met |= f.oneof
		if set {
			met |= f.need
		}
		failed = failed || number == m.error
	}
	if open := m.needs &^ met; open != 0 && !failed {
		for i, n := range m.names {
			if open&(1<<i) != 0 {
				return &Problem{Reason: n.reason, Field: n.name}
			}
		}
	}
	return nil
}
