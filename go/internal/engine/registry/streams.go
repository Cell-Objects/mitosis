package registry

import (
	"sync"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
)

var streamFields = map[protoreflect.FullName]bool{
	"cellobjects.engine.v1.Body.stream":                  true,
	"cellobjects.engine.v1.ContainerExec.stdin_stream":   true,
	"cellobjects.engine.v1.ContainerReply.stderr_stream": true,
	"cellobjects.engine.v1.ContainerReply.stdout_stream": true,
	"cellobjects.engine.v1.ModuleStream.stream":          true,
	"cellobjects.engine.v1.RpcData.v8_stream":            true,
	"cellobjects.engine.v1.TcpConnect.write_stream":      true,
	"cellobjects.engine.v1.TcpReply.read_stream":         true,
	"cellobjects.engine.v1.TcpStartTls.write_stream":     true,
	"cellobjects.engine.v1.Worker.src_stream":            true,
	"cellobjects.engine.v1.WsStream.stream":              true,
}

type step struct {
	field protoreflect.FieldDescriptor
	names bool
}

var steps = sync.OnceValue(func() map[protoreflect.MessageDescriptor][]step {
	found := map[protoreflect.MessageDescriptor][]step{}
	var all []protoreflect.MessageDescriptor
	var list func(protoreflect.MessageDescriptors)
	list = func(messages protoreflect.MessageDescriptors) {
		for i := range messages.Len() {
			all = append(all, messages.Get(i))
			list(messages.Get(i).Messages())
		}
	}
	list(wire.File_engine_v1_engine_proto.Messages())
	for grew := true; grew; {
		grew = false
		for _, m := range all {
			var of []step
			for i := range m.Fields().Len() {
				f := m.Fields().Get(i)
				names := streamFields[f.FullName()]
				if names || f.Message() != nil && !f.IsMap() && len(found[f.Message()]) > 0 {
					of = append(of, step{f, names})
				}
			}
			if len(of) > len(found[m]) {
				found[m], grew = of, true
			}
		}
	}
	return found
})

func Streams(m proto.Message) []uint64 {
	if m == nil {
		return nil
	}
	r := m.ProtoReflect()
	if kind := r.Descriptor().Oneofs().ByName("msg"); kind != nil {
		f := r.WhichOneof(kind)
		if f == nil || len(steps()[f.Message()]) == 0 {
			return nil
		}
		r = r.Get(f).Message()
	}
	return collect(nil, steps(), r)
}

func collect(found []uint64, steps map[protoreflect.MessageDescriptor][]step, m protoreflect.Message) []uint64 {
	for _, s := range steps[m.Descriptor()] {
		switch {
		case !m.Has(s.field):
		case s.names:
			if handle := m.Get(s.field).Uint(); handle != 0 {
				found = append(found, handle)
			}
		case s.field.IsList():
			items := m.Get(s.field).List()
			for i := range items.Len() {
				found = collect(found, steps, items.Get(i).Message())
			}
		default:
			found = collect(found, steps, m.Get(s.field).Message())
		}
	}
	return found
}
