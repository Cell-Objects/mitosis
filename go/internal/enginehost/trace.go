package enginehost

import (
	"encoding/binary"
	"net"

	"google.golang.org/protobuf/proto"

	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
)

type traceConn struct {
	net.Conn
	pending []byte
	emit    func(*wire.FromEngine)
}

func (c *traceConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.pending = append(c.pending, p[:n]...)
	for len(c.pending) >= 4 {
		size := int(binary.BigEndian.Uint32(c.pending))
		if len(c.pending) < 4+size {
			break
		}
		message := new(wire.FromEngine)
		if proto.Unmarshal(c.pending[4:4+size], message) == nil && message.GetStream() == nil && message.GetLaneCredit() == nil {
			c.emit(message)
		}
		c.pending = c.pending[4+size:]
	}
	if len(c.pending) == 0 {
		c.pending = nil
	}
	return n, err
}

func KindOf(message *wire.FromEngine) string {
	reflected := message.ProtoReflect()
	if field := reflected.WhichOneof(reflected.Descriptor().Oneofs().ByName("msg")); field != nil {
		return string(field.Name())
	}
	return "none"
}
