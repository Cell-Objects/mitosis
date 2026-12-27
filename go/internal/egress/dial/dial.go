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
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
)

var VisitorAddress = []string{"Cf-Connecting-Ip", "X-Real-Ip"}

type Config struct {
	Policy   Policy                           `required:"says where a Worker's fetch() may go"`
	Internal *Internal                        `required:"says where the node's internal listener is, so that a Worker is kept away from it"`
	Site     net.Addr                         `optional:"the websites of this machine answer at 80 and 443 only"`
	Limits   func(tenant string) Limits       `optional:"a customer has no limit of its own"`
	Resolver *net.Resolver                    `optional:"the system's resolver"`
	Now      func() time.Time                 `optional:"the system's clock"`
	Log      func(tenant string) *slog.Logger `optional:"nobody is told of a refusal but the Worker"`
	Probes   policyline.Probes
}

type Dialer struct {
	policy   Policy
	internal *Internal
	sites    []uint16
	limits   *limiter
	resolver *net.Resolver
	probes   policyline.Probes

	log      func(tenant string) *slog.Logger
	now      func() time.Time
	mu       sync.Mutex
	refusals map[string]*refusals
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
	if _, err := c.Internal.local(); err != nil && c.Log != nil && !c.Policy.AllowsProxy() {
		c.Log("").Warn("the system does not say which addresses are this machine's (on Linux a service unit needs AF_NETLINK for it): "+
			"a Worker reaches every port of its public ones", logline.Error(err))
	}
	return &Dialer{
		policy:   c.Policy,
		internal: c.Internal,
		sites:    sites(c.Site),
		limits:   &limiter{limits: c.Limits, now: c.Now, tenants: make(map[string]*usage)},
		resolver: c.Resolver,
		probes:   c.Probes,
		log:      c.Log,
		now:      c.Now,
		refusals: make(map[string]*refusals),
	}
}

func (d *Dialer) refusalsOf(tenant string) *refusals {
	if d.log == nil {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	r := d.refusals[tenant]
	if r == nil {
		r = &refusals{log: d.log(tenant), now: d.now}
		d.refusals[tenant] = r
	}
	return r
}

func (d *Dialer) Policy() Policy { return d.policy }

func (d *Dialer) Admit(t Target) error {
	if err := traceHost(t, "admit", d.allowHost(t)); err != nil {
		d.refusalsOf(t.Tenant).note(err, false)
		return err
	}
	return d.limits.start(t.Tenant)
}

func (d *Dialer) Dial(ctx context.Context, t Target) (*Conn, error) {
	if err := traceHost(t, "dial", d.allowHost(t)); err != nil {
		d.refusalsOf(t.Tenant).note(err, true)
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
			err = traceAddr(t, addr, d.allowAddr(t, addr))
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
		d.refusalsOf(t.Tenant).note(err, true)
		return nil, err
	}
	tcp, ok := conn.(*net.TCPConn)
	if !ok {
		_ = conn.Close()
		d.limits.close(t.Tenant)
		return nil, fmt.Errorf("the connection to %s is a %T, not TCP", conn.RemoteAddr(), conn)
	}
	if raw, err := tcp.SyscallConn(); err == nil {
		line.LimitUnsent(raw)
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
