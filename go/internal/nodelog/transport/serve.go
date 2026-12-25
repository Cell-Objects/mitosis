package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

const (
	serveBatchFrames = 64
	serveReadChunk   = 64 * 1024
)

type Stream interface {
	io.ReadWriteCloser
	TryRead(p []byte) (int, error)
}

type Appender interface {
	AppendBatch(ctx context.Context, batch *wire.AppendBatch) []wire.AppendResp
}

func ServeStream(ctx context.Context, stream Stream, store Appender, clock Clock, log *slog.Logger) error {
	defer func() { _ = stream.Close() }()
	defer context.AfterFunc(ctx, func() { _ = stream.Close() })()
	frames := frameReader{stream: stream}
	var carried *wire.AppendReq
	cycleStarted := clock.Now()
	for {
		var head wire.AppendReq
		if carried != nil {
			head, carried = *carried, nil
		} else {
			req, err := frames.next()
			if outcome.Ended(err) {
				return nil
			}
			if err != nil {
				return err
			}
			head = req
		}
		readDone := clock.Now()
		if idle := readDone - cycleStarted; idle >= time.Second {
			log.Warn("stream reader idle past one second", "event", "log_serve_idle", "idle_ms", idle.Milliseconds())
		}
		batch := wire.NewAppendBatch(head)
		for batch.FrameCount() < serveBatchFrames {
			req, ok, err := frames.tryNext()
			if err != nil {
				return err
			}
			if !ok {
				break
			}
			if !batch.TryPush(req) {
				carried = &req
				break
			}
		}
		decodeDone := clock.Now()
		answers := store.AppendBatch(ctx, batch)
		appendDone := clock.Now()
		var out bytes.Buffer
		for _, answer := range answers {
			body, err := json.Marshal(answer)
			if err != nil {
				return err
			}
			_ = wire.WriteFrame(&out, body)
		}
		if _, err := stream.Write(out.Bytes()); err != nil {
			return err
		}
		ackDone := clock.Now()
		log.Info("served one stream append commit",
			"event", "log_serve_cycle",
			"frames", batch.FrameCount(),
			"entries", batch.EntryCount(),
			"read_ms", (readDone - cycleStarted).Milliseconds(),
			"decode_ms", (decodeDone - readDone).Milliseconds(),
			"append_ms", (appendDone - decodeDone).Milliseconds(),
			"ack_ms", (ackDone - appendDone).Milliseconds())
		cycleStarted = ackDone
	}
}

type frameReader struct {
	stream Stream
	store  []byte
	from   int
}

func (r *frameReader) take() (wire.AppendReq, bool, error) {
	frame, rest, ok, err := wire.TakeBufferedFrame(r.store[r.from:])
	if err != nil || !ok {
		return wire.AppendReq{}, false, err
	}
	r.from = len(r.store) - len(rest)
	req, err := wire.DecodeAppend(frame)
	return req, err == nil, err
}

func (r *frameReader) room() []byte {
	if cap(r.store)-len(r.store) < serveReadChunk {
		kept := r.store[r.from:]
		grown := r.store[:0]
		if need := len(kept) + serveReadChunk; need > cap(r.store) || len(kept) > cap(r.store)/2 {
			grown = make([]byte, 0, max(need, 2*len(kept)))
		}
		r.store, r.from = append(grown, kept...), 0
	}
	return r.store[len(r.store):cap(r.store)]
}

func (r *frameReader) next() (wire.AppendReq, error) {
	for {
		if req, ok, err := r.take(); ok || err != nil {
			return req, err
		}
		n, err := r.stream.Read(r.room())
		r.store = r.store[:len(r.store)+n]
		if n > 0 {
			continue
		}
		if outcome.Ended(err) && len(r.store) > r.from {
			return wire.AppendReq{}, errors.New("stream closed mid-frame")
		}
		if err != nil {
			return wire.AppendReq{}, err
		}
	}
}

func (r *frameReader) tryNext() (wire.AppendReq, bool, error) {
	for {
		if req, ok, err := r.take(); ok || err != nil {
			return req, ok, err
		}
		n, err := r.stream.TryRead(r.room())
		r.store = r.store[:len(r.store)+n]
		if n > 0 {
			continue
		}
		if err != nil && !outcome.Ended(err) {
			return wire.AppendReq{}, false, err
		}
		return wire.AppendReq{}, false, nil
	}
}
