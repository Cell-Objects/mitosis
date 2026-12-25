package httpauth

import (
	"net/netip"
	"strconv"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
)

const MaxAuthority = 260

const maxPort = 65535

type AuthorityKind uint8

const (
	AuthorityReject AuthorityKind = iota
	AuthorityUse
	AuthorityNeedsURLParser
)

func AuthorityDecision(authority string) AuthorityKind {
	switch {
	case !validAuthority(authority):
		return AuthorityReject
	case hasIDNLabel(authority):
		return AuthorityNeedsURLParser
	default:
		return AuthorityUse
	}
}

func validAuthority(authority string) bool {
	if authority == "" || len(authority) > MaxAuthority {
		return false
	}
	var afterHost string
	if tail, ok := strings.CutPrefix(authority, "["); ok {
		literal, rest, found := strings.Cut(tail, "]")
		if !found || !validIPv6Literal(literal) {
			return false
		}
		afterHost = rest
	} else {
		end := strings.IndexByte(authority, ':')
		if end < 0 {
			end = len(authority)
		}
		if !validRegName(authority[:end]) {
			return false
		}
		afterHost = authority[end:]
	}
	if port, ok := strings.CutPrefix(afterHost, ":"); ok {
		return validPort(port)
	}
	return afterHost == ""
}

func validIPv6Literal(literal string) bool {
	if strings.IndexByte(literal, '%') >= 0 {
		return false
	}
	addr, err := netip.ParseAddr(literal)
	return err == nil && addr.Is6()
}

func validRegName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		b := name[i]
		if !arith.IsASCIIAlnum(b) && b != '_' && b != '-' && b != '.' {
			return false
		}
	}
	labels := strings.TrimSuffix(name, ".")
	last := labels[strings.LastIndexByte(labels, '.')+1:]
	if !readsAsNumber(last) {
		return true
	}
	octets := strings.Split(labels, ".")
	if len(octets) != 4 {
		return false
	}
	for _, octet := range octets {
		if !validOctet(octet) {
			return false
		}
	}
	return true
}

func readsAsNumber(label string) bool {
	if digits, ok := cutHexPrefix(label); ok {
		for i := 0; i < len(digits); i++ {
			if !arith.IsASCIIHexDigit(digits[i]) {
				return false
			}
		}
		return true
	}
	return label != "" && arith.AllDigits(label)
}

func cutHexPrefix(label string) (string, bool) {
	if digits, ok := strings.CutPrefix(label, "0x"); ok {
		return digits, true
	}
	return strings.CutPrefix(label, "0X")
}

func validOctet(octet string) bool {
	if octet == "" || !arith.AllDigits(octet) || (octet != "0" && octet[0] == '0') {
		return false
	}
	n, err := strconv.ParseUint(octet, 10, 32)
	return err == nil && n <= 255
}

func validPort(port string) bool {
	if port == "" || !arith.AllDigits(port) {
		return false
	}
	n, err := strconv.ParseUint(port, 10, 32)
	return err == nil && n <= maxPort
}

func hasIDNLabel(authority string) bool {
	for _, label := range strings.Split(authority, ".") {
		if len(label) >= 4 && arith.ASCIIEqualFold(label[:4], "xn--") {
			return true
		}
	}
	return false
}

func CanonicalScheme(scheme string) (string, bool) {
	switch {
	case arith.ASCIIEqualFold(scheme, "http"):
		return "http", true
	case arith.ASCIIEqualFold(scheme, "https"):
		return "https", true
	default:
		return "", false
	}
}
