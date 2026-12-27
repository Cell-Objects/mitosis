//go:build !linux

package dial

import (
	"net"
	"net/netip"
	"strings"
)

func localPrefixes() ([]netip.Prefix, error) {
	own, err := net.InterfaceAddrs()
	if err != nil {
		return nil, err
	}
	var local []netip.Prefix
	for _, one := range own {
		text, _, _ := strings.Cut(one.String(), "/")
		addr, err := netip.ParseAddr(text)
		if err != nil {
			return nil, err
		}
		addr = addr.WithZone("").Unmap()
		local = append(local, netip.PrefixFrom(addr, addr.BitLen()))
	}
	return local, nil
}
