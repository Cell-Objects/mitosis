package dial

import (
	"net"
	"net/netip"
	"slices"
)

const internalListener = "the address is this node's internal listener"

type Internal struct {
	listen  netip.AddrPort
	address netip.AddrPort
	name    Endpoint
	local   func() ([]netip.Prefix, error)
}

func NewInternal(listener net.Addr, advertise string) *Internal {
	listen, err := netip.ParseAddrPort(listener.String())
	if err != nil {
		return nil
	}
	i := &Internal{listen: plain(listen), local: localPrefixes}
	if advertise == "" {
		return i
	}
	if address, err := netip.ParseAddrPort(advertise); err == nil {
		i.address = plain(address)
		return i
	}
	host, port, err := splitHostPort(advertise)
	if err != nil {
		return nil
	}
	i.name = endpoint(Target{Host: host, Port: port})
	return i
}

func plain(at netip.AddrPort) netip.AddrPort {
	return netip.AddrPortFrom(at.Addr().WithZone("").Unmap(), at.Port())
}

func (i *Internal) named(t Target) bool { return i.name.Host != "" && endpoint(t) == i.name }

func (i *Internal) at(address netip.AddrPort) bool {
	address = plain(address)
	if address == i.address {
		return true
	}
	if address.Port() != i.listen.Port() {
		return false
	}
	addr := address.Addr()
	if addr == i.listen.Addr() || addr.IsUnspecified() {
		return true
	}
	return i.listen.Addr().IsUnspecified() && (addr.IsLoopback() || i.ofThisMachine(addr))
}

func (i *Internal) ofThisMachine(addr netip.Addr) bool {
	local, err := i.local()
	return err != nil || holds(local, addr)
}

func holds(prefixes []netip.Prefix, addr netip.Addr) bool {
	return slices.ContainsFunc(prefixes, func(p netip.Prefix) bool { return p.Contains(addr) })
}

func sites(public net.Addr) []uint16 {
	ports := []uint16{80, 443}
	if at, ok := public.(*net.TCPAddr); ok && !at.IP.IsLoopback() {
		ports = append(ports, at.AddrPort().Port())
	}
	return ports
}

func (d *Dialer) allowHost(t Target) error {
	if d.internal.named(t) {
		return &Denied{Target: t, Why: internalListener}
	}
	if addr, err := netip.ParseAddr(t.Host); err == nil && d.internal.at(netip.AddrPortFrom(addr, t.Port)) {
		return &Denied{Target: t, Why: internalListener}
	}
	return d.policy.AllowHost(t)
}

func (d *Dialer) allowAddr(t Target, address netip.AddrPort) error {
	if d.internal.at(address) {
		return &Denied{Target: t, Addr: address, Why: internalListener}
	}
	t.behind = d.behindTheFirewall
	return d.policy.AllowAddr(t, address)
}

func (d *Dialer) behindTheFirewall(address netip.AddrPort) bool {
	if slices.Contains(d.sites, address.Port()) {
		return false
	}
	local, err := d.internal.local()
	return err == nil && slices.ContainsFunc(local, func(p netip.Prefix) bool {
		return p.Bits() > 0 && p.Contains(address.Addr())
	})
}
