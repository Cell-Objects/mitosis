package conn

import (
	"encoding/binary"
	"errors"
	"io"
	"math/bits"
	"sync"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
)

const (
	fieldSeq        = 1
	fieldCell       = 2
	fieldEpoch      = 3
	fieldReqID      = 4
	fieldOp         = 5
	fieldStream     = 100
	fieldLaneCredit = 101
	maxField        = 107
)

const (
	headerLen = 4
	seqOffset = headerLen + 1
	seqEnd    = seqOffset + 8
	opOffset  = seqEnd + 1
)

type class uint8

const (
	unknown class = iota
	request
	reply
	event
	flow
)

type kind struct {
	class class
	limit int
}

type kinds [maxField + 1]kind

var toEngine, fromEngine = directions()

func directions() (to, from *kinds) {
	const control, report = 64 << 10, 1 << 20
	to, from = new(kinds), new(kinds)
	set := func(k *kinds, c class, limit, first, last int) {
		for i := first; i <= last; i++ {
			k[i] = kind{c, limit}
		}
	}
	for _, r := range [][2]int{{10, 19}, {28, 28}, {30, 36}, {38, 39}, {50, 55}, {57, 58}} {
		set(to, request, MaxFrame, r[0], r[1])
		set(from, reply, control, r[0], r[1])
	}
	for _, f := range []int{17, 18, 19, 50, 51} {
		from[f].limit = MaxFrame
	}
	from[15].limit = report
	set(to, event, MaxFrame, 56, 56)

	for _, r := range [][2]int{{37, 37}, {70, 82}} {
		set(from, request, MaxFrame, r[0], r[1])
		set(to, reply, MaxFrame, r[0], r[1])
	}
	from[70].limit = control
	set(from, event, 2<<10, 83, 83)
	set(from, event, control, 90, 99)
	from[92].limit = report
	from[95].limit = MaxFrame
	set(from, event, control, 102, 102)
	set(from, event, control, 103, 104)
	set(from, event, 16<<10, 105, 105)
	set(from, event, 16<<10, 106, 106)
	set(from, event, 2<<10, 107, 107)

	for _, k := range []*kinds{to, from} {
		set(k, flow, MaxChunk+ChunkOverhead, fieldStream, fieldStream)
		set(k, flow, 2<<20, fieldLaneCredit, fieldLaneCredit)
	}
	return to, from
}

type buffer struct{ b []byte }

const minShift, maxShift = 8, 17

var pools [maxShift - minShift + 1]sync.Pool

func newBuffer(n int) *buffer {
	shift := max(bits.Len(uint(max(n, 1)-1)), minShift)
	if shift > maxShift {
		return &buffer{make([]byte, 0, n)}
	}
	if b, ok := pools[shift-minShift].Get().(*buffer); ok {
		b.b = b.b[:0]
		return b
	}
	return &buffer{make([]byte, 0, 1<<shift)}
}

func (b *buffer) free() {
	shift := bits.Len(uint(cap(b.b))) - 1
	if shift >= minShift && shift <= maxShift && cap(b.b) == 1<<shift {
		pools[shift-minShift].Put(b)
	}
}

func (b *buffer) payload() int { return len(b.b) - headerLen }

func (b *buffer) stamp(seq uint64) {
	binary.BigEndian.PutUint32(b.b, uint32(b.payload()))
	binary.LittleEndian.PutUint64(b.b[seqOffset:], seq)
}

func (b *buffer) stampOp(op uint64) { binary.LittleEndian.PutUint64(b.b[opOffset:], op) }

func startFrame(size int, withOp bool) *buffer {
	b := newBuffer(headerLen + 18 + size)
	b.b = append(b.b, 0, 0, 0, 0)
	b.b = protowire.AppendTag(b.b, fieldSeq, protowire.Fixed64Type)
	b.b = protowire.AppendFixed64(b.b, 0)
	if withOp {
		b.b = protowire.AppendTag(b.b, fieldOp, protowire.Fixed64Type)
		b.b = protowire.AppendFixed64(b.b, 0)
	}
	return b
}

type head struct {
	cell  string
	epoch uint64
	reqID uint64
}

func (h head) append(b []byte) []byte {
	if h.cell != "" {
		b = protowire.AppendTag(b, fieldCell, protowire.BytesType)
		b = protowire.AppendString(b, h.cell)
	}
	if h.epoch != 0 {
		b = protowire.AppendTag(b, fieldEpoch, protowire.VarintType)
		b = protowire.AppendVarint(b, h.epoch)
	}
	if h.reqID != 0 {
		b = protowire.AppendTag(b, fieldReqID, protowire.VarintType)
		b = protowire.AppendVarint(b, h.reqID)
	}
	return b
}

func payloadSize(m proto.Message, h head, withOp bool) int {
	size := 9 + proto.Size(m)
	if withOp {
		size += 9
	}
	if h != (head{}) {
		size += len(h.append(nil))
	}
	return size
}

func encodeMessage(m proto.Message, h head, withOp bool, size int) (*buffer, error) {
	b := startFrame(size, withOp)
	b.b = h.append(b.b)
	out, err := proto.MarshalOptions{UseCachedSize: true}.MarshalAppend(b.b, m)
	if err != nil {
		return nil, err
	}
	if b.b = out; b.payload() != size {
		return nil, errors.New("engine message changed while it was being sent")
	}
	return b, nil
}

func encodeStream(h head, handle uint64, body protoreflect.FieldNumber, m proto.Message) *buffer {
	inner, err := proto.Marshal(m)
	if err != nil {
		panic(err)
	}
	var frame []byte
	frame = protowire.AppendTag(frame, 1, protowire.VarintType)
	frame = protowire.AppendVarint(frame, handle)
	frame = protowire.AppendTag(frame, body, protowire.BytesType)
	frame = protowire.AppendBytes(frame, inner)
	b := startFrame(len(frame)+len(h.cell)+40, false)
	b.b = h.append(b.b)
	b.b = protowire.AppendTag(b.b, fieldStream, protowire.BytesType)
	b.b = protowire.AppendBytes(b.b, frame)
	return b
}

func encodeLaneCredit(m *wire.LaneCredit) *buffer {
	inner, err := proto.Marshal(m)
	if err != nil {
		panic(err)
	}
	b := startFrame(len(inner)+16, false)
	b.b = protowire.AppendTag(b.b, fieldLaneCredit, protowire.BytesType)
	b.b = protowire.AppendBytes(b.b, inner)
	return b
}

const (
	frameOpen, frameData, frameCredit, frameEnd, frameReset    = 2, 3, 4, 5, 6
	frameCancel, frameTransfer, frameDone                      = 7, 8, 9
	dataSeq, dataSlab, dataInline, dataTicket, streamHandleNum = 1, 2, 3, 4, 1
)

func encodeData(handle, seq uint64, data []byte, ticket *wire.Ticket) (*buffer, error) {
	var held []byte
	if ticket != nil {
		var err error
		if held, err = proto.Marshal(ticket); err != nil {
			return nil, err
		}
	}
	inner := 1 + protowire.SizeVarint(seq) + 1 + protowire.SizeBytes(len(data))
	if ticket != nil {
		inner += 1 + protowire.SizeBytes(len(held))
	}
	frame := 1 + protowire.SizeVarint(handle) + 1 + protowire.SizeBytes(inner)
	b := startFrame(frame+8, false)
	b.b = protowire.AppendTag(b.b, fieldStream, protowire.BytesType)
	b.b = protowire.AppendVarint(b.b, uint64(frame))
	b.b = protowire.AppendTag(b.b, streamHandleNum, protowire.VarintType)
	b.b = protowire.AppendVarint(b.b, handle)
	b.b = protowire.AppendTag(b.b, frameData, protowire.BytesType)
	b.b = protowire.AppendVarint(b.b, uint64(inner))
	b.b = protowire.AppendTag(b.b, dataSeq, protowire.VarintType)
	b.b = protowire.AppendVarint(b.b, seq)
	if ticket != nil {
		b.b = protowire.AppendTag(b.b, dataTicket, protowire.BytesType)
		b.b = protowire.AppendBytes(b.b, held)
	}
	b.b = protowire.AppendTag(b.b, dataInline, protowire.BytesType)
	b.b = protowire.AppendBytes(b.b, data)
	return b, nil
}

func readFrame(r io.Reader) (*buffer, error) {
	var header [headerLen]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(header[:])
	if n > MaxFrame {
		return nil, violation("frame of %d bytes", n)
	}
	b := newBuffer(int(n))
	b.b = b.b[:n]
	if _, err := io.ReadFull(r, b.b); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return b, nil
}

type envelope struct {
	head
	seq   uint64
	op    uint64
	field int
	body  []byte
}

func fields(b []byte, visit func(num protowire.Number, scalar uint64, bytes []byte, typ protowire.Type) error) error {
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return violation("malformed field tag")
		}
		b = b[n:]
		var scalar uint64
		var raw []byte
		switch typ {
		case protowire.VarintType:
			scalar, n = protowire.ConsumeVarint(b)
		case protowire.Fixed64Type:
			scalar, n = protowire.ConsumeFixed64(b)
		case protowire.Fixed32Type:
			var v uint32
			v, n = protowire.ConsumeFixed32(b)
			scalar = uint64(v)
		case protowire.BytesType:
			raw, n = protowire.ConsumeBytes(b)
		default:
			return violation("unsupported wire type %d", typ)
		}
		if n < 0 {
			return violation("malformed field %d", num)
		}
		b = b[n:]
		if err := visit(num, scalar, raw, typ); err != nil {
			return err
		}
	}
	return nil
}

func scan(b []byte, in *kinds) (envelope, error) {
	var e envelope
	var seen [fieldOp + 1]bool
	want := [...]protowire.Type{
		fieldSeq: protowire.Fixed64Type, fieldCell: protowire.BytesType, fieldEpoch: protowire.VarintType,
		fieldReqID: protowire.VarintType, fieldOp: protowire.Fixed64Type,
	}
	err := fields(b, func(num protowire.Number, scalar uint64, raw []byte, typ protowire.Type) error {
		if num > fieldOp {
			if num > maxField || in[num].class == unknown || typ != protowire.BytesType {
				return violation("unknown message kind %d", num)
			}
			if e.field != 0 {
				return violation("two messages in one envelope")
			}
			e.field, e.body = int(num), raw
			return nil
		}
		if seen[num] || typ != want[num] {
			return violation("envelope field %d is repeated or mistyped", num)
		}
		seen[num] = true
		switch num {
		case fieldSeq:
			e.seq = scalar
		case fieldCell:
			if len(raw) > maxCell || !utf8.Valid(raw) {
				return violation("bad cell name")
			}
			e.cell = string(raw)
		case fieldEpoch:
			e.epoch = scalar
		case fieldReqID:
			e.reqID = scalar
		case fieldOp:
			e.op = scalar
		}
		return nil
	})
	switch {
	case err != nil:
		return e, err
	case e.field == 0:
		return e, violation("empty envelope")
	case len(b) > in[e.field].limit:
		return e, violation("message kind %d of %d bytes", e.field, len(b))
	}
	return e, nil
}

func decodeCost(b []byte, d protoreflect.MessageDescriptor) (int, error) {
	cost := 0
	err := fields(b, func(num protowire.Number, _ uint64, raw []byte, typ protowire.Type) error {
		cost += 32
		f := d.Fields().ByNumber(num)
		if typ != protowire.BytesType || f == nil || f.Message() == nil {
			return nil
		}
		inner, err := decodeCost(raw, f.Message())
		if cost += 96 + inner; cost > maxDecodeExtra {
			return violation("message would decode to far more memory than its size")
		}
		return err
	})
	return cost, err
}

func decode(b []byte, m proto.Message) error {
	if len(b) > 64<<10 {
		if _, err := decodeCost(b, m.ProtoReflect().Descriptor()); err != nil {
			return err
		}
	}
	if err := proto.Unmarshal(b, m); err != nil {
		return violation("message did not decode")
	}
	return nil
}
