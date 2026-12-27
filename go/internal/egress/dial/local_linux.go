package dial

import (
	"encoding/binary"
	"errors"
	"net/netip"
	"syscall"
)

var errLocalRoutes = errors.New("the kernel's list of local routes is not whole or cannot be read")

func localPrefixes() ([]netip.Prefix, error) {
	answer, err := syscall.NetlinkRIB(syscall.RTM_GETROUTE, syscall.AF_UNSPEC)
	if err != nil {
		return nil, err
	}
	return localRoutes(answer)
}

func localRoutes(answer []byte) ([]netip.Prefix, error) {
	messages, err := syscall.ParseNetlinkMessage(answer)
	if err != nil {
		return nil, err
	}
	var local []netip.Prefix
	for _, m := range messages {
		switch m.Header.Type {
		case syscall.RTM_NEWROUTE:
			prefix, is, err := localRoute(&m)
			if err != nil {
				return nil, err
			}
			if is {
				local = append(local, prefix)
			}
		case syscall.NLMSG_DONE:
			if len(local) == 0 || len(m.Data) < 4 || binary.NativeEndian.Uint32(m.Data) != 0 {
				return nil, errLocalRoutes
			}
			return local, nil
		}
	}
	return nil, errLocalRoutes
}

func localRoute(m *syscall.NetlinkMessage) (prefix netip.Prefix, is bool, err error) {
	if len(m.Data) < syscall.SizeofRtMsg || len(m.Data)%syscall.RTA_ALIGNTO != 0 {
		return prefix, false, errLocalRoutes
	}
	family, bits, kind := m.Data[0], int(m.Data[1]), m.Data[7]
	if kind != syscall.RTN_LOCAL || family != syscall.AF_INET && family != syscall.AF_INET6 {
		return prefix, false, nil
	}
	attributes, err := syscall.ParseNetlinkRouteAttr(m)
	if err != nil {
		return prefix, false, err
	}
	to := netip.IPv4Unspecified()
	if family == syscall.AF_INET6 {
		to = netip.IPv6Unspecified()
	}
	named := bits == 0
	for _, a := range attributes {
		if a.Attr.Type == syscall.RTA_DST {
			addr, ok := netip.AddrFromSlice(a.Value)
			if !ok || addr.BitLen() != to.BitLen() {
				return prefix, false, errLocalRoutes
			}
			to, named = addr, true
		}
	}
	prefix = netip.PrefixFrom(to, bits)
	if !named || !prefix.IsValid() {
		return prefix, false, errLocalRoutes
	}
	return prefix, true, nil
}
