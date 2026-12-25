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

	"github.com/gorilla/websocket"
)

func IsUpgrade(header http.Header) bool {
	return hasToken(header["Connection"], "upgrade") && hasToken(header["Upgrade"], "websocket")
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

func CheckHandshake(method string, header http.Header) (status int, err error) {
	if method != http.MethodGet {
		return http.StatusMethodNotAllowed, errors.New("a WebSocket handshake is a GET")
	}
	if !hasToken(header["Sec-Websocket-Version"], "13") {
		return http.StatusBadRequest, errors.New("Sec-Websocket-Version must be 13")
	}
	if len(header["Sec-Websocket-Key"]) == 0 {
		return http.StatusBadRequest, errors.New("Sec-WebSocket-Key header is missing")
	}
	key, err := base64.StdEncoding.DecodeString(header.Get("Sec-Websocket-Key"))
	if err != nil || len(key) != 16 {
		return http.StatusBadRequest, errors.New("Sec-WebSocket-Key header is malformed")
	}
	return 0, nil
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

type headless struct {
	net.Conn
	mu   sync.Mutex
	seen []byte
	done bool
}

var headEnd = []byte("\r\n\r\n")

func (c *headless) Write(p []byte) (int, error) {
	c.mu.Lock()
	if c.done {
		c.mu.Unlock()
		return c.Conn.Write(p)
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
		if _, err := c.Conn.Write(rest); err != nil {
			return 0, err
		}
	}
	return len(p), nil
}

func (c *headless) CloseWrite() error {
	if half, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return half.CloseWrite()
	}
	return nil
}
