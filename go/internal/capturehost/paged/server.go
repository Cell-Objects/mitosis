package paged

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

type Reader interface {
	GetRange(ctx context.Context, key string, offset, length uint64) ([]byte, error)
}

const (
	DefaultMaxBytes = 8 << 20
	DefaultReads    = 16
)

type Server struct {
	reader   Reader
	maxBytes uint64
	reads    chan struct{}

	mu      sync.Mutex
	objects map[string][]string
}

func New(reader Reader, maxBytes uint64, reads int) *Server {
	if maxBytes == 0 {
		maxBytes = DefaultMaxBytes
	}
	if reads <= 0 {
		reads = DefaultReads
	}
	return &Server{reader: reader, maxBytes: maxBytes, reads: make(chan struct{}, reads), objects: map[string][]string{}}
}

func (s *Server) Register(vfs string, objects []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.objects[vfs] = objects
}

func (s *Server) Drop(vfs string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.objects, vfs)
}

func (s *Server) Registered() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.objects)
}

func refuse(kind wire.ErrorKind, format string, args ...any) *wire.PageRunReply {
	return &wire.PageRunReply{Error: &wire.Error{Kind: kind, Message: fmt.Sprintf(format, args...)}}
}

func (s *Server) Read(ctx context.Context, request *wire.PageRunRequest) (reply *wire.PageRunReply) {
	if trace.Replica.On() {
		began := time.Now()
		defer func() {
			var bytes uint64
			for _, run := range request.GetRuns() {
				bytes += run.GetLen()
			}
			outcome := "ok"
			var err error
			if reply.GetError() != nil {
				outcome, err = "refused", fmt.Errorf("%s: %s", reply.GetError().GetKind(), reply.GetError().GetMessage())
			}
			trace.Replica.Event(ctx, "replica.page_runs", slog.String("vfs", request.GetVfs()),
				trace.In(map[string]uint64{"runs": uint64(len(request.GetRuns())), "bytes": bytes}), trace.Outcome(outcome), trace.Err(err), trace.Dur(time.Since(began)))
		}()
	}
	s.mu.Lock()
	objects, ok := s.objects[request.GetVfs()]
	s.mu.Unlock()
	if !ok {
		return refuse(wire.ErrorKind_ERROR_KIND_NOT_FOUND, "no paged vfs %q", request.GetVfs())
	}
	var total uint64
	for _, run := range request.GetRuns() {
		if uint64(run.GetObject()) >= uint64(len(objects)) {
			return refuse(wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, "object %d of %d", run.GetObject(), len(objects))
		}
		if run.GetLen() == 0 || run.GetLen() > s.maxBytes || total+run.GetLen() > s.maxBytes {
			return refuse(wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, "page runs of more than %d bytes, or an empty one", s.maxBytes)
		}
		total += run.GetLen()
	}
	select {
	case s.reads <- struct{}{}:
		defer func() { <-s.reads }()
	case <-ctx.Done():
		return refuse(wire.ErrorKind_ERROR_KIND_CANCELLED, "%v", context.Cause(ctx))
	}
	reply = &wire.PageRunReply{Runs: make([]*wire.PageRunData, 0, len(request.GetRuns()))}
	for _, run := range request.GetRuns() {
		body, err := s.reader.GetRange(ctx, objects[run.GetObject()], run.GetOffset(), run.GetLen())
		if err != nil {
			if ctx.Err() != nil {
				return refuse(wire.ErrorKind_ERROR_KIND_CANCELLED, "%v", context.Cause(ctx))
			}
			return refuse(wire.ErrorKind_ERROR_KIND_UPSTREAM, "read object %d: %v", run.GetObject(), err)
		}
		if uint64(len(body)) != run.GetLen() {
			return refuse(wire.ErrorKind_ERROR_KIND_UPSTREAM, "object %d holds %d of %d bytes at %d",
				run.GetObject(), len(body), run.GetLen(), run.GetOffset())
		}
		reply.Runs = append(reply.Runs, &wire.PageRunData{Kind: &wire.PageRunData_Inline{Inline: body}})
	}
	return reply
}
