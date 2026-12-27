package client

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/egress/dial"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
)

type Config struct {
	Dialer *dial.Dialer   `required:"the egress policy: it admits and dials every connection"`
	Roots  *x509.CertPool `optional:"what fetch() trusts (dial.FetchRoots)"`
	Reach  time.Duration
	Stall  time.Duration
	Linger time.Duration
}

type Client struct{ config Config }

func New(config Config) *Client {
	parts.Must(config)
	if config.Roots == nil {
		config.Roots = dial.FetchRoots()
	}
	origin := policyline.Defaults().Origin
	if config.Reach <= 0 {
		config.Reach = origin.Reach
	}
	if config.Stall <= 0 {
		config.Stall = origin.Socket.Stall
	}
	if config.Linger <= 0 {
		config.Linger = origin.Socket.Linger
	}
	return &Client{config}
}

func (c *Client) Linger() time.Duration { return c.config.Linger }

func (c *Client) Stall() time.Duration { return c.config.Stall }

type Request struct {
	Tenant string
	Host   string
	Port   uint16
	Secure bool
}

func (c *Client) Dial(ctx context.Context, r Request) (*Conn, error) {
	ctx, cancel := context.WithTimeoutCause(ctx, c.config.Reach, errTimeout)
	defer cancel()
	target := dial.Target{Tenant: r.Tenant, Host: unbracketed(r.Host), Port: r.Port, Channel: dial.Connect}
	err := c.config.Dialer.Admit(target)
	var raw *dial.Conn
	if err == nil {
		raw, err = c.config.Dialer.Dial(ctx, target)
	}
	if err != nil {
		return nil, worded(fmt.Sprintf("connection to %s:%d", r.Host, r.Port), err)
	}
	l := newLine(raw, c.config.Stall)
	if r.Secure {
		return c.handshake(ctx, l, r.Host, true)
	}
	return c.conn(l), nil
}

func (c *Client) handshake(ctx context.Context, l *line, host string, strict bool) (*Conn, error) {
	name := unbracketed(host)
	if !validName(name) {
		_ = l.Close()
		return nil, &Error{Text: "invalid TLS server name: invalid dns name"}
	}
	session, err := dial.Handshake(ctx, l, name, c.config.Roots)
	if errors.Is(err, net.ErrClosed) {
		return nil, ErrClosed
	}
	if err != nil {
		return nil, worded("TLS handshake", err)
	}
	conn := c.conn(l)
	conn.session, conn.strict = session, strict
	return conn, nil
}

func unbracketed(host string) string {
	if inner, ok := strings.CutPrefix(host, "["); ok {
		if inner, ok := strings.CutSuffix(inner, "]"); ok {
			return inner
		}
	}
	return host
}

func validName(s string) bool {
	if _, err := netip.ParseAddr(s); err == nil {
		return true
	}
	s = strings.TrimSuffix(s, ".")
	if s == "" || len(s) > 253 {
		return false
	}
	for _, label := range strings.Split(s, ".") {
		if label == "" || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for i := 0; i < len(label); i++ {
			c := label[i]
			if (c|0x20 < 'a' || c|0x20 > 'z') && (c < '0' || c > '9') && c != '-' && c != '_' {
				return false
			}
		}
	}
	return true
}
