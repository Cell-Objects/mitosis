package dial

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"

	"github.com/Cell-Objects/mitosis-go/go/internal/line"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
)

type Config struct {
	Policy   Policy                     `required:"says where a Worker's fetch() may go"`
	Limits   func(tenant string) Limits `optional:"a customer has no limit of its own"`
	Resolver *net.Resolver              `optional:"the system's resolver"`
	Now      func() time.Time           `optional:"the system's clock"`
	Log      *slog.Logger
	Probes   policyline.Probes
}

type Dialer struct {
	policy   Policy
	limits   *limiter
	resolver *net.Resolver
	refusals *refusals
	probes   policyline.Probes
}

func New(c Config) *Dialer {
	parts.Must(c)
	if c.Limits == nil {
		c.Limits = func(string) Limits { return Limits{} }
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	if c.Probes == (policyline.Probes{}) {
		c.Probes = policyline.Defaults().Origin.Probes
	}
	return &Dialer{
		policy:   c.Policy,
		limits:   &limiter{limits: c.Limits, now: c.Now, tenants: make(map[string]*usage)},
		resolver: c.Resolver,
		refusals: &refusals{log: c.Log, now: c.Now},
		probes:   c.Probes,
	}
}

func (d *Dialer) Policy() Policy { return d.policy }

func (d *Dialer) Admit(t Target) error {
	if err := traceHost(t, "admit", d.policy.AllowHost(t)); err != nil {
		d.refusals.note(err, false)
		return err
	}
	return d.limits.start(t.Tenant)
}

func (d *Dialer) Dial(ctx context.Context, t Target) (*Conn, error) {
	if err := traceHost(t, "dial", d.policy.AllowHost(t)); err != nil {
		d.refusals.note(err, true)
		return nil, err
	}
	if err := d.limits.open(t.Tenant); err != nil {
		return nil, err
	}
	var mu sync.Mutex
	var denied error
	dialer := line.Dialer(0, d.probes, func(_ context.Context, _, address string, _ syscall.RawConn) error {
		addr, err := netip.ParseAddrPort(address)
		if err == nil {
			err = traceAddr(t, addr, d.policy.AllowAddr(t, addr))
		}
		if err != nil {
			mu.Lock()
			denied = err
			mu.Unlock()
		}
		return err
	})
	dialer.Resolver = d.resolver
	conn, err := dialer.DialContext(ctx, "tcp", net.JoinHostPort(t.Host, strconv.Itoa(int(t.Port))))
	if err != nil {
		d.limits.close(t.Tenant)
		if cause := context.Cause(ctx); cause != nil {
			return nil, cause
		}
		mu.Lock()
		defer mu.Unlock()
		var no *Denied
		if denied != nil && !errors.As(err, &no) {
			err = errors.Join(denied, err)
		}
		d.refusals.note(err, true)
		return nil, err
	}
	tcp, ok := conn.(*net.TCPConn)
	if !ok {
		_ = conn.Close()
		d.limits.close(t.Tenant)
		return nil, fmt.Errorf("the connection to %s is a %T, not TCP", conn.RemoteAddr(), conn)
	}
	return &Conn{TCPConn: tcp, done: func() { d.limits.close(t.Tenant) }}, nil
}

type Conn struct {
	*net.TCPConn
	once   sync.Once
	done   func()
	sawEOF atomic.Bool
}

func (c *Conn) Read(p []byte) (int, error) {
	n, err := c.TCPConn.Read(p)
	if outcome.Ended(err) {
		c.sawEOF.Store(true)
	}
	return n, err
}

func (c *Conn) SawEOF() bool { return c.sawEOF.Load() }

func (c *Conn) SinceData() time.Duration {
	raw, err := c.TCPConn.SyscallConn()
	if err != nil {
		return 0
	}
	return line.SinceData(raw)
}

func (c *Conn) Close() error {
	err := net.ErrClosed
	c.once.Do(func() {
		err = c.TCPConn.Close()
		c.done()
	})
	return err
}
