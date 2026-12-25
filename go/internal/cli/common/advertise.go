package common

import (
	"errors"
	"fmt"
	"math"
	"net/netip"
	"strconv"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
)

type Advertise struct {
	Addr netip.AddrPort
	Host string
	Port uint16
}

const publicScope = "operator-routed network"

var (
	sharedOverlay = netip.MustParsePrefix("100.64.0.0/10")
	broadcast     = netip.AddrFrom4([4]byte{255, 255, 255, 255})
)

func (a Advertise) Scope() string {
	if a.Host != "" {
		return "resolved by each peer"
	}
	ip := a.Addr.Addr()
	if ip.Is4In6() {
		return publicScope
	}
	switch {
	case ip.IsLoopback():
		return "same host only"
	case ip.IsPrivate(), sharedOverlay.Contains(ip):
		return "private network"
	case ip.IsLinkLocalUnicast():
		return "local link only"
	}
	return publicScope
}

func (a Advertise) IsPublicIP() bool {
	return a.Host == "" && a.Addr.IsValid() && a.Scope() == publicScope
}

func (a Advertise) String() string {
	if a.Host != "" {
		return a.Host + ":" + strconv.Itoa(int(a.Port))
	}
	return a.Addr.String()
}

func ParseAdvertise(value string) (Advertise, error) {
	var none Advertise
	value = strings.TrimSpace(value)
	if address, err := netip.ParseAddrPort(value); err == nil {
		ip := address.Addr()
		switch {
		case address.Port() == 0:
			return none, errors.New("--advertise must use a nonzero port")
		case ip.IsUnspecified() || ip.IsMulticast() && !ip.Is4In6():
			return none, fmt.Errorf("--advertise must be a concrete unicast address, not %s", address)
		case ip == broadcast:
			return none, errors.New("--advertise cannot use the IPv4 broadcast address")
		}
		return Advertise{Addr: address}, nil
	}
	colon := strings.LastIndexByte(value, ':')
	if colon < 0 {
		return none, errors.New("--advertise must be HOST:PORT or IP:PORT, such as node1.example.com:8080")
	}
	host := value[:colon]
	port, problem := parseUint(value[colon+1:], math.MaxUint16)
	switch {
	case problem != "":
		return none, fmt.Errorf("--advertise port %s is not a number between 1 and 65535: %w",
			DebugString(value[colon+1:]), errors.New(problem))
	case port == 0:
		return none, errors.New("--advertise must use a nonzero port")
	case !isDNSName(host):
		return none, fmt.Errorf("--advertise host %s is not a valid hostname or IP address", DebugString(host))
	}
	return Advertise{Host: host, Port: uint16(port)}, nil
}

func isDNSName(host string) bool {
	if host == "" || len(host) > 253 {
		return false
	}
	for label := range strings.SplitSeq(host, ".") {
		if label == "" || len(label) > 63 || strings.HasPrefix(label, "-") || strings.HasSuffix(label, "-") {
			return false
		}
		for i := 0; i < len(label); i++ {
			if !arith.IsASCIIAlnum(label[i]) && label[i] != '-' {
				return false
			}
		}
	}
	return true
}
