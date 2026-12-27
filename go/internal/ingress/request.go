package ingress

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/peerauth"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/cellcall"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/reply"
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
	log       *slog.Logger
	ctx       context.Context
	cancel    context.CancelCauseFunc
	header    http.Header
	body      *clientBody
	held      *line.Share
	candid    bool
	numbered  *Number
	closing   bool
	kept      bool
	admit     func()
	uncounted bool
	began     time.Time
	path      string
	query     string
	host, url string
	opened    bool
	headed    atomic.Bool
}

func (s *Server) newExchange(w http.ResponseWriter, r *http.Request) *exchange {
	x := &exchange{w: w, r: r, control: http.NewResponseController(w), server: s, log: s.config.Log, conn: connOf(r),
		closing: s.Draining() || !r.ProtoAtLeast(1, 1),
		admit:   func() {}, began: time.Now()}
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
	defer func() {
		if !x.kept {
			x.cancel(nil)
		}
	}()
	defer x.held.End()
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
	if r.Host != "" {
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

func (x *exchange) payload() (body peertunnel.Body, ok bool) {
	length := x.r.ContentLength
	if length > x.server.config.MaxBody {
		x.sentence(http.StatusRequestEntityTooLarge, reply.Fixed("request body too large"))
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
	data, err := x.held.ReadAll(io.LimitReader(demanded{x.body}, limit+1), nil)
	if int64(len(data)) > limit {
		return nil, peertunnel.ErrBodyTooLarge
	}
	return data, err
}

func (x *exchange) takePlace(uploads *line.Unfinished) (place *line.Share, ok bool) {
	place = uploads.Begin(x.giveWay)
	if err := place.Take(1); err != nil {
		x.tooMany(reply.Fixed("as many uploads are under way as the node takes at once; try again later"))
		return nil, false
	}
	x.body.mu.Lock()
	defer x.body.mu.Unlock()
	x.body.place = place
	return place, true
}

func (x *exchange) giveWay(why error) {
	x.body.mu.Lock()
	if x.body.out {
		x.body.mu.Unlock()
		return
	}
	x.cancel(why)
	x.body.mu.Unlock()
	x.body.interrupt()
}

func (x *exchange) refuseBody(what string, err error) {
	if errors.Is(context.Cause(x.ctx), cellcall.ErrShutdown) {
		x.draining()
		return
	}
	if gaveWay(err) || gaveWay(context.Cause(x.ctx)) {
		x.tooSlow()
		return
	}
	if errors.Is(err, line.ErrNoRoom) {
		x.tooMany(reply.Fixed("the node holds as much that has not arrived whole as it may; try again later"))
		return
	}
	if silent(err) {
		x.silentUpload()
		return
	}
	if errors.Is(err, peertunnel.ErrBodyTooLarge) || errors.Is(err, peerauth.ErrBodyTooLarge) {
		x.sentence(http.StatusRequestEntityTooLarge, reply.Fixed("request body too large"))
		return
	}
	x.refuse(http.StatusBadRequest, reply.Fixed("invalid request body"), "invalid "+what+" body: "+err.Error())
}

type clientBody struct {
	x      *exchange
	source io.Reader
	upload *line.Upload
	place  *line.Share

	reading sync.Mutex
	mu      sync.Mutex
	out     bool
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
	b.place.Moved(n)
	if err != nil {
		b.place.End()
	}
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
	if b.ended || b.closed || b.x.headed.Load() {
		return
	}
	b.place.Waits()
	if b.upload != nil {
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
	b.place.Moved(0)
	if b.upload != nil {
		b.upload.Moved()
	}
}

func (b *clientBody) leaveLine() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.out = true
	b.place.End()
	if b.upload != nil {
		b.upload.Moved()
	}
	return !gaveWay(context.Cause(b.x.ctx))
}

type demanded struct{ b *clientBody }

func (d demanded) Read(p []byte) (int, error) {
	d.b.Waits()
	n, err := d.b.Read(p)
	d.b.Moved()
	return n, err
}

func (d demanded) Close() error { return d.b.Close() }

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

func gaveWay(err error) bool {
	return errors.Is(err, policyline.OwnLimit{Whose: policyline.GaveWay})
}
