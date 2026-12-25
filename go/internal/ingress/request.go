package ingress

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/cellcall"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/requesturl"
	"github.com/Cell-Objects/mitosis-go/go/internal/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/peertunnel"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const (
	streamThreshold = 1 << 20
	uploadGrace     = 2 * time.Second
	maxHeaders      = 100
)

type exchange struct {
	w         http.ResponseWriter
	r         *http.Request
	control   *http.ResponseController
	conn      *conn
	server    *Server
	ctx       context.Context
	cancel    context.CancelCauseFunc
	header    http.Header
	body      *clientBody
	closing   bool
	admit     func()
	uncounted bool
	began     time.Time
	path      string
	query     string
	headed    atomic.Bool
}

func (s *Server) newExchange(w http.ResponseWriter, r *http.Request) *exchange {
	x := &exchange{w: w, r: r, control: http.NewResponseController(w), server: s, conn: connOf(r), closing: s.Draining(), admit: func() {}, began: time.Now()}
	x.ctx, x.cancel = context.WithCancelCause(trace.Carry(s.ctx, r.Context()))
	x.path, x.query, _ = strings.Cut(requesturl.PathAndQuery(r.RequestURI), "?")
	if err := x.control.EnableFullDuplex(); err != nil {
		s.config.Log.Error("a ResponseWriter wrapper hides the connection's controller", "event", "response_controller_hidden", logline.Error(err))
	}
	x.header = workerHeader(r)
	x.body = &clientBody{x: x, left: s.config.MaxBody, ended: r.Body == nil || r.Body == http.NoBody, source: r.Body}
	if !x.body.ended {
		if upload, err := line.NewUpload(w, r.Body, s.config.Lines.Visitor.SilentUpload); err == nil {
			x.body.source, x.body.upload = upload, upload
		}
	}
	return x
}

func (x *exchange) run(handle func(*exchange)) {
	if !x.uncounted {
		x.server.running.Add(1)
		defer x.server.running.Add(-1)
	}
	defer x.cancel(nil)
	defer x.traceEnded()
	defer context.AfterFunc(x.r.Context(), func() { x.leave(x.departure()) })()
	defer func() { x.admit() }()
	handle(x)
	x.body.abandon()
}

func (x *exchange) leave(cause error) {
	if silent(cause) && x.headed.Load() {
		return
	}
	x.cancel(cause)
}

func workerHeader(r *http.Request) http.Header {
	header := r.Header.Clone()
	if r.Host != "" && (strings.HasPrefix(r.RequestURI, "/") || r.RequestURI == "*") {
		header["Host"] = []string{r.Host}
	}
	if len(r.TransferEncoding) > 0 {
		header["Transfer-Encoding"] = slices.Clone(r.TransferEncoding)
	}
	if len(r.Trailer) > 0 {
		var names []string
		for name := range r.Trailer {
			names = append(names, name)
		}
		slices.Sort(names)
		header["Trailer"] = []string{strings.Join(names, ", ")}
	}
	return header
}

func tooManyHeaders(header http.Header) bool {
	count := 0
	for _, values := range header {
		count += len(values)
	}
	return count > maxHeaders
}

func (x *exchange) url() string { return x.server.config.URLs.Build(x.header, x.r.RequestURI) }

func (x *exchange) payload() (body peertunnel.Body, ok bool) {
	length := x.r.ContentLength
	if length > x.server.config.MaxBody {
		x.text(http.StatusRequestEntityTooLarge, "request body too large")
		return body, false
	}
	bodyless := x.r.Method == http.MethodGet || x.r.Method == http.MethodHead || length == 0
	if bodyless || length > 0 && length < streamThreshold {
		limit := min(x.server.config.MaxBody, streamThreshold)
		data, err := x.collect(limit)
		if err != nil {
			x.refuseBody("request", err)
			return body, false
		}
		return peertunnel.Body{Bytes: data}, true
	}
	return peertunnel.Body{Stream: x.body, Length: length}, true
}

func (x *exchange) collect(limit int64) ([]byte, error) {
	if x.r.ContentLength > limit {
		return nil, peertunnel.ErrBodyTooLarge
	}
	var buffer bytes.Buffer
	if x.r.ContentLength > 0 {
		buffer.Grow(int(min(x.r.ContentLength, streamThreshold)))
	}
	n, err := io.Copy(&buffer, io.LimitReader(demanded{x.body}, limit+1))
	if n > limit {
		return nil, peertunnel.ErrBodyTooLarge
	}
	return buffer.Bytes(), err
}

func (x *exchange) refuseBody(what string, err error) {
	if errors.Is(context.Cause(x.ctx), cellcall.ErrShutdown) {
		x.draining()
		return
	}
	if silent(err) {
		x.silentUpload()
		return
	}
	if errors.Is(err, peertunnel.ErrBodyTooLarge) {
		x.text(http.StatusRequestEntityTooLarge, "request body too large")
		return
	}
	x.text(http.StatusBadRequest, "invalid "+what+" body: "+err.Error())
}

type clientBody struct {
	x      *exchange
	source io.Reader
	upload *line.Upload

	reading sync.Mutex
	mu      sync.Mutex
	left    int64
	ended   bool
	closed  bool
	inRead  bool
}

func (b *clientBody) Read(p []byte) (int, error) {
	b.reading.Lock()
	defer b.reading.Unlock()
	b.mu.Lock()
	left, ended, closed := b.left, b.ended, b.closed
	b.inRead = !ended && !closed && len(p) > 0
	b.mu.Unlock()
	if ended {
		return 0, io.EOF
	}
	if closed {
		return 0, http.ErrBodyReadAfterClose
	}
	if len(p) == 0 {
		return 0, nil
	}
	source := b.source
	if source == nil {
		source = b.x.r.Body
	}
	n, err := source.Read(p[:min(int64(len(p)), left+1)])
	b.mu.Lock()
	defer b.mu.Unlock()
	b.inRead = false
	if int64(n) > left {
		return 0, peertunnel.ErrBodyTooLarge
	}
	b.left -= int64(n)
	if silent(err) && !b.closed && !b.x.headed.Load() {
		b.x.cancel(err)
	}
	if err != nil && b.upload != nil {
		b.upload.Moved()
	}
	switch {
	case outcome.Ended(err):
		b.ended = true
	case err != nil && b.closed:
		return n, http.ErrBodyReadAfterClose
	case silent(err):
	case err != nil:
		b.x.cancel(b.x.departure())
	}
	return n, err
}

func (b *clientBody) Waits() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.upload != nil && !b.ended && !b.closed && !b.x.headed.Load() {
		b.upload.Waits()
	}
}

func (b *clientBody) lowerUpload(app time.Duration) {
	if b.upload != nil {
		b.upload.Lower(app)
	}
}

func (b *clientBody) uploadLimit() time.Duration {
	if b.upload != nil {
		return b.upload.Limit()
	}
	return b.x.server.config.Lines.Visitor.SilentUpload
}

func (b *clientBody) Moved() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.upload != nil {
		b.upload.Moved()
	}
}

type demanded struct{ b *clientBody }

func (d demanded) Read(p []byte) (int, error) {
	d.b.Waits()
	n, err := d.b.Read(p)
	d.b.Moved()
	return n, err
}

func (b *clientBody) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	return nil
}

func (b *clientBody) interrupt() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	switch {
	case !b.inRead:
	case b.x.r.ProtoMajor == 2:
		_ = b.x.control.SetReadDeadline(time.Unix(1, 0))
	case b.x.conn != nil:
		b.x.conn.interrupt()
	}
}

func (b *clientBody) complete() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.ended
}

func (b *clientBody) abandon() {
	b.interrupt()
	b.reading.Lock()
	defer b.reading.Unlock()
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.ended && b.x.r.ProtoMajor == 1 {
		_ = b.x.control.SetReadDeadline(time.Now().Add(uploadGrace))
	}
}

func (x *exchange) passThrough() *http.Request {
	if (x.closing || x.server.Draining()) && x.r.ProtoMajor == 1 {
		x.w.Header()["Connection"] = []string{"close"}
	}
	x.body.mu.Lock()
	x.body.left = math.MaxInt64 - 1
	x.body.mu.Unlock()
	request := *x.r
	request.Body = x.body
	return &request
}

func contentLength(header http.Header, length int64) {
	header["Content-Length"] = []string{strconv.FormatInt(length, 10)}
}

func (x *exchange) departure() error {
	if x.body != nil && x.body.upload != nil && x.body.upload.Expired() {
		return policyline.OwnLimit{Whose: policyline.SilentUpload}
	}
	if x.conn == nil {
		return cellcall.ErrDisconnected
	}
	return x.conn.departure()
}

func silent(err error) bool {
	var end policyline.End
	return errors.As(err, &end) && end == policyline.End(policyline.OwnLimit{Whose: policyline.SilentUpload})
}
