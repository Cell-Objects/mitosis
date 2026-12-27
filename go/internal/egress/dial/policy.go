package dial

import (
	"fmt"
	"net/netip"
	"slices"
	"strings"
)

type Target struct {
	Tenant       string
	Host         string
	Port         uint16
	Redirect     bool
	Channel      Channel
	behind       func(netip.AddrPort) bool
	Scheme, From string
}

type Channel string

const (
	Fetch     Channel = ""
	Connect   Channel = "connect"
	WebSocket Channel = "websocket"
	R2Open    Channel = "r2-open"
)

type Policy interface {
	AllowHost(t Target) error
	AllowAddr(t Target, addr netip.AddrPort) error
	AllowsProxy() bool
}

type Denied struct {
	Target Target
	Addr   netip.AddrPort
	Why    string
}

func (d *Denied) Internal() bool { return d.Why == internalListener }

func (d *Denied) Error() string {
	if d.Internal() {
		return d.Why
	}
	host := d.Target.Host
	if addr, err := netip.ParseAddr(host); err == nil {
		host = addr.String()
	}
	text := fmt.Sprintf("egress policy refused %s: %s; %s=public", host, d.Why, ModeVar)
	if d.entry() != "" {
		text += ", and " + AllowVar + " does not name it"
	}
	return text
}

func (d *Denied) entry() string {
	if d.Internal() || d.Target.Redirect || d.Why == metadata || d.Addr.Addr().Zone() != "" {
		return ""
	}
	at := endpoint(d.Target)
	if e, err := parseEntry(at.String()); err != nil || e.Endpoint != at {
		return ""
	}
	return at.String()
}

type Open struct{}

func (Open) AllowHost(Target) error                 { return nil }
func (Open) AllowAddr(Target, netip.AddrPort) error { return nil }
func (Open) AllowsProxy() bool                      { return true }

type Public struct {
	AllowHosts, DenyHosts []string
	DenyPorts             []uint16
	Allow                 []netip.Prefix
	AllowEndpoints        []Endpoint
	Entries               []Entry
}

type Endpoint struct {
	Host string
	Port uint16
}

func (e Endpoint) String() string {
	if addr, err := netip.ParseAddr(e.Host); err == nil {
		return netip.AddrPortFrom(addr, e.Port).String()
	}
	return fmt.Sprintf("%s:%d", e.Host, e.Port)
}

func (p *Public) AllowsProxy() bool { return false }

func endpoint(t Target) Endpoint {
	host := strings.ToLower(strings.TrimSuffix(t.Host, "."))
	if addr, err := netip.ParseAddr(host); err == nil && addr.Zone() == "" {
		host = addr.String()
	}
	return Endpoint{Host: host, Port: t.Port}
}

func (p *Public) listed(t Target) bool {
	return slices.Contains(p.AllowEndpoints, endpoint(t))
}

func (p *Public) AllowHost(t Target) error {
	if p.listed(t) && !t.Redirect {
		return nil
	}
	host := strings.ToLower(strings.TrimSuffix(t.Host, "."))
	ports := p.DenyPorts
	if ports == nil {
		ports = []uint16{25}
	}
	for _, port := range ports {
		if t.Port == port {
			return &Denied{Target: t, Why: fmt.Sprintf("port %d is blocked", port)}
		}
	}
	if matches(p.DenyHosts, host) {
		return &Denied{Target: t, Why: "the name is blocked"}
	}
	if len(p.AllowHosts) > 0 && !matches(p.AllowHosts, host) {
		return &Denied{Target: t, Why: "the name is not on the allow list"}
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		return p.AllowAddr(t, netip.AddrPortFrom(addr, t.Port))
	}
	return nil
}

func matches(list []string, host string) bool {
	for _, entry := range list {
		entry = strings.ToLower(strings.TrimSuffix(entry, "."))
		if rest, below := strings.CutPrefix(entry, "*"); below && strings.HasPrefix(rest, ".") {
			if len(host) > len(rest) && strings.HasSuffix(host, rest) {
				return true
			}
		} else if host == entry {
			return true
		}
	}
	return false
}

type rangeOf struct {
	prefix netip.Prefix
	words  string
}

func ranges(list ...string) []rangeOf {
	out := make([]rangeOf, len(list)/2)
	for i := range out {
		out[i] = rangeOf{netip.MustParsePrefix(list[2*i]), list[2*i+1]}
	}
	return out
}

const metadata = "the cloud metadata address is blocked"

var (
	closedV4 = ranges(
		"169.254.0.0/16", metadata,
		"168.63.129.16/32", metadata,
		"100.100.100.200/32", metadata,
		"192.0.0.192/32", metadata,
		"0.0.0.0/8", "unspecified",
		"10.0.0.0/8", "private",
		"100.64.0.0/10", "carrier-grade NAT",
		"127.0.0.0/8", "loopback",
		"172.16.0.0/12", "private",
		"192.0.0.0/24", "IETF protocol-assignment",
		"192.0.2.0/24", "documentation",
		"192.88.99.0/24", "reserved",
		"192.168.0.0/16", "private",
		"198.18.0.0/15", "benchmarking",
		"198.51.100.0/24", "documentation",
		"203.0.113.0/24", "documentation",
		"224.0.0.0/4", "multicast",
		"240.0.0.0/4", "reserved",
	)
	publicV6 = netip.MustParsePrefix("2000::/3")
	closedV6 = ranges(
		"2001::/23", "IETF protocol-assignment",
		"2001:db8::/32", "documentation",
		"3fff::/20", "documentation",
	)
	namedV6 = ranges(
		"::1/128", "loopback",
		"::/128", "unspecified",
		"ff00::/8", "multicast",
		"fd00:ec2::254/128", metadata,
		"fd20:ce::254/128", metadata,
		"fc00::/7", "IPv6 unique-local",
		"fe80::/10", metadata,
		"fec0::/10", "IPv6 site-local",
		"64:ff9b:1::/48", "NAT64 local-use",
		"100::/63", "IPv6 discard-only",
		"5f00::/16", "IPv6 segment-routing",
	)
	nat64      = netip.MustParsePrefix("64:ff9b::/96")
	sixToFour  = netip.MustParsePrefix("2002::/16")
	teredo     = netip.MustParsePrefix("2001::/32")
	compatible = netip.MustParsePrefix("::/96")
)

func carried(addr netip.Addr) (netip.Addr, string) {
	b := addr.As16()
	last := [4]byte(b[12:16])
	switch {
	case addr.Is4In6():
		return addr.Unmap(), "IPv4-mapped"
	case nat64.Contains(addr):
		return netip.AddrFrom4(last), "NAT64"
	case sixToFour.Contains(addr):
		return netip.AddrFrom4([4]byte(b[2:6])), "6to4"
	case teredo.Contains(addr):
		return netip.AddrFrom4([4]byte{^last[0], ^last[1], ^last[2], ^last[3]}), "Teredo"
	case compatible.Contains(addr) && addr != netip.IPv6Unspecified() && addr != netip.IPv6Loopback():
		return netip.AddrFrom4(last), "IPv4-compatible"
	}
	return addr, ""
}

func blocked(words string) string {
	if words == metadata {
		return words
	}
	return words + " addresses are blocked"
}

func find(list []rangeOf, addr netip.Addr) (string, bool) {
	for _, r := range list {
		if r.prefix.Contains(addr) {
			return r.words, true
		}
	}
	return "", false
}

func closedWhy(addr netip.Addr, form string) string {
	if addr.Is4() {
		words, closed := find(closedV4, addr)
		switch {
		case !closed:
			return ""
		case words == metadata || form == "":
			return blocked(words)
		}
		return blocked(form + " " + words)
	}
	if !publicV6.Contains(addr) {
		words, named := find(namedV6, addr)
		if !named {
			words = "reserved"
		}
		return blocked(words)
	}
	if words, closed := find(closedV6, addr); closed {
		return blocked(words)
	}
	return ""
}

func (p *Public) AllowAddr(t Target, ap netip.AddrPort) error {
	addr := ap.Addr()
	deny := func(why string) error {
		if t.Redirect && p.listed(t) {
			why = "a redirect may not lead to an allow-listed host:port"
		}
		return &Denied{Target: t, Addr: ap, Why: why}
	}
	if !addr.IsValid() || addr.Zone() != "" {
		return deny("addresses with a zone are blocked")
	}
	if p.listed(t) && !t.Redirect {
		return nil
	}
	for _, prefix := range p.Allow {
		if prefix.Contains(addr) {
			return nil
		}
	}
	addr, form := carried(addr)
	if why := closedWhy(addr, form); why != "" {
		return deny(why)
	}
	if t.behind != nil && t.behind(netip.AddrPortFrom(addr, ap.Port())) {
		return deny("an address of this machine is open for its websites only")
	}
	return nil
}
