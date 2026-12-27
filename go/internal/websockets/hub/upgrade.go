package hub

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"errors"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/reply"
)

func IsUpgrade(header http.Header) bool {
	return hasToken(header["Connection"], "upgrade") && hasToken(header["Upgrade"], "websocket")
}

func WantsSocket(header http.Header) bool {
	return hasToken(header["Upgrade"], "websocket")
}

func hasToken(values []string, token string) bool {
	for _, line := range values {
		for part := range strings.SplitSeq(line, ",") {
			if strings.EqualFold(strings.Trim(part, " \t\r\n\f"), token) {
				return true
			}
		}
	}
	return false
}

func CheckHandshake(r *http.Request) (status int, refusal reply.Text) {
	header := r.Header
	if r.Method != http.MethodGet {
		return http.StatusMethodNotAllowed, reply.Fixed("ws upgrade: a WebSocket handshake is a GET")
	}
	if r.ContentLength != 0 {
		return http.StatusBadRequest, reply.Fixed("ws upgrade: a WebSocket handshake has no body")
	}
	if !hasToken(header["Sec-Websocket-Version"], "13") {
		return http.StatusBadRequest, reply.Fixed("ws upgrade: Sec-Websocket-Version must be 13")
	}
	if len(header["Sec-Websocket-Key"]) == 0 {
		return http.StatusBadRequest, reply.Fixed("ws upgrade: Sec-WebSocket-Key header is missing")
	}
	key, err := base64.StdEncoding.DecodeString(header.Get("Sec-Websocket-Key"))
	if err != nil || len(key) != 16 {
		return http.StatusBadRequest, reply.Fixed("ws upgrade: Sec-WebSocket-Key header is malformed")
	}
	return 0, reply.Text{}
}

func ForwardsHeader(name string) bool {
	switch strings.ToLower(name) {
	case "connection", "upgrade", "sec-websocket-accept", "keep-alive", "te", "trailer", "content-length",
		"transfer-encoding", "sec-websocket-key", "sec-websocket-version", "sec-websocket-extensions":
		return false
	}
	return true
}

type Conn struct {
	net.Conn
	ws *websocket.Conn
}

func (c *Conn) resting() time.Duration {
	if watched, ok := c.Conn.(interface{ Resting() time.Duration }); ok {
		return watched.Resting()
	}
	return 0
}

var upgrader = websocket.Upgrader{
	ReadBufferSize:  4 << 10,
	WriteBufferSize: 4 << 10,
	CheckOrigin:     func(*http.Request) bool { return true },
	Error:           func(http.ResponseWriter, *http.Request, int, error) {},
}

func (c *Conn) Subprotocol() string { return c.ws.Subprotocol() }

func Upgrade(w http.ResponseWriter, r *http.Request, header http.Header) (*Conn, error) {
	forwarded := http.Header{}
	for name, values := range header {
		if ForwardsHeader(name) {
			forwarded[http.CanonicalHeaderKey(name)] = values
		}
	}
	ws, err := upgrader.Upgrade(w, r, forwarded)
	if err != nil {
		return nil, err
	}
	return &Conn{Conn: ws.NetConn(), ws: ws}, nil
}

func UpgradeStream(stream net.Conn) (*Conn, error) {
	r := &http.Request{Method: http.MethodGet, Header: streamHandshake(), ProtoMajor: 1, ProtoMinor: 1}
	return Upgrade(&streamWriter{conn: &headless{Conn: stream}, header: http.Header{}}, r, nil)
}

func streamHandshake() http.Header {
	return http.Header{
		"Connection":            {"Upgrade"},
		"Upgrade":               {"websocket"},
		"Sec-Websocket-Version": {"13"},
		"Sec-Websocket-Key":     {base64.StdEncoding.EncodeToString([]byte("cellobjects-tun!"))},
	}
}

type streamWriter struct {
	conn   net.Conn
	header http.Header
}

func (w *streamWriter) Header() http.Header { return w.header }
func (w *streamWriter) Write([]byte) (int, error) {
	return 0, errors.New("the stream has no HTTP answer")
}
func (w *streamWriter) WriteHeader(int) {}

func (w *streamWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	empty := bufio.NewReader(bytes.NewReader(nil))
	return w.conn, bufio.NewReadWriter(empty, bufio.NewWriter(w.conn)), nil
}

const piece = 64 << 10

type headless struct {
	net.Conn
	waits atomic.Pointer[time.Time]
	mu    sync.Mutex
	seen  []byte
	done  bool
}

var headEnd = []byte("\r\n\r\n")

func (c *headless) Write(p []byte) (int, error) {
	c.mu.Lock()
	if c.done {
		c.mu.Unlock()
		return c.pass(p)
	}
	c.seen = append(c.seen, p...)
	end := bytes.Index(c.seen, headEnd)
	if end < 0 {
		c.seen = c.seen[max(0, len(c.seen)-len(headEnd)+1):]
		c.mu.Unlock()
		return len(p), nil
	}
	rest := bytes.Clone(c.seen[end+len(headEnd):])
	c.seen, c.done = nil, true
	c.mu.Unlock()
	if len(rest) > 0 {
		if _, err := c.pass(rest); err != nil {
			return 0, err
		}
	}
	return len(p), nil
}

func (c *headless) pass(p []byte) (written int, err error) {
	defer c.waits.Store(nil)
	for {
		began := time.Now()
		c.waits.Store(&began)
		n, err := c.Conn.Write(p[written:min(len(p), written+piece)])
		if written += n; err != nil || written == len(p) {
			return written, err
		}
	}
}

func (c *headless) Resting() time.Duration {
	if began := c.waits.Load(); began != nil {
		return time.Since(*began)
	}
	return 0
}

func (c *headless) CloseWrite() error {
	if half, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return half.CloseWrite()
	}
	return nil
}
