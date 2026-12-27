package trace

import (
	"bufio"
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/url"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/shown"
)

func Handler(c Category, name string, h http.Handler) http.Handler {
	return &tracedHandler{cat: c, name: name, next: h}
}

type tracedHandler struct {
	cat  Category
	name string
	next http.Handler
}

func (t *tracedHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !t.cat.On() {
		t.next.ServeHTTP(w, r)
		return
	}
	t.serve(w, r)
}

func (t *tracedHandler) serve(w http.ResponseWriter, r *http.Request) {
	ctx, span := t.cat.Begin(r.Context(), t.name,
		slog.String("method", r.Method), slog.String("uri", r.RequestURI), slog.String("proto", r.Proto),
		slog.String("host", r.Host), slog.String("remote", r.RemoteAddr), slog.Int64("content_length", r.ContentLength),
		In(r.Header))
	rec := &recorder{ResponseWriter: w}
	finished := false
	defer func() {
		outcome := "ok"
		switch {
		case !finished:
			outcome = "panic"
		case rec.hijacked:
			outcome = "hijacked"
		case rec.status == 0:
			outcome = "no_answer"
		case r.Context().Err() != nil:
			outcome = "client_gone"
		case rec.status >= 500:
			outcome = "server_error"
		case rec.status >= 400:
			outcome = "client_error"
		}
		status := rec.status
		span.End(slog.Int("status", status), slog.Int64("bytes", rec.bytes), Outcome(outcome),
			Err(context.Cause(r.Context())), Out(w.Header()))
	}()
	t.next.ServeHTTP(rec, r.WithContext(ctx))
	finished = true
}

type recorder struct {
	http.ResponseWriter
	status   int
	bytes    int64
	hijacked bool
}

func (r *recorder) WriteHeader(status int) {
	if r.status == 0 || r.status < 200 {
		r.status = status
	}
	r.ResponseWriter.WriteHeader(status)
}

func (r *recorder) Write(p []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	n, err := r.ResponseWriter.Write(p)
	r.bytes += int64(n)
	return n, err
}

func (r *recorder) Flush() {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	_ = http.NewResponseController(r.ResponseWriter).Flush()
}

func (r *recorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := http.NewResponseController(r.ResponseWriter).Hijack()
	if err == nil {
		r.hijacked = true
		if r.status == 0 {
			r.status = http.StatusSwitchingProtocols
		}
	}
	return conn, rw, err
}

func (r *recorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

func Transport(c Category, name string, next http.RoundTripper) http.RoundTripper {
	return &tracedTransport{cat: c, name: name, next: next}
}

type tracedTransport struct {
	cat  Category
	name string
	next http.RoundTripper
}

func (t *tracedTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if !t.cat.On() {
		return t.next.RoundTrip(r)
	}
	_, span := t.cat.Begin(r.Context(), t.name,
		slog.String("method", r.Method), slog.String("url", t.address(r.URL)), slog.String("proto", r.Proto),
		slog.Int64("content_length", r.ContentLength), In(r.Header))
	response, err := t.next.RoundTrip(r)
	if err != nil {
		span.End(Outcome("error"), Err(err))
		return response, err
	}
	span.End(slog.Int("status", response.StatusCode), slog.String("proto", response.Proto),
		slog.Int64("content_length", response.ContentLength), Outcome("answered"), Out(response.Header))
	return response, nil
}

func (t *tracedTransport) address(u *url.URL) string {
	if t.cat == Egress {
		return Called(u)
	}
	return u.String()
}

func Called(u *url.URL) string {
	if Egress.Asked() {
		return u.String()
	}
	return shown.Site(u)
}

func (t *tracedTransport) Unwrap() http.RoundTripper { return t.next }
