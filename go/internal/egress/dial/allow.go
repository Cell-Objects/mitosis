package dial

import (
	"fmt"
	"net/netip"
	"strconv"
	"strings"
)

const (
	ModeVar  = "CELLOBJECTS_EGRESS"
	AllowVar = "CELLOBJECTS_EGRESS_ALLOW"
)

const (
	celldModeVar  = "CELLD_EGRESS"
	celldAllowVar = "CELLD_EGRESS_ALLOW"
)

func FromSettings(mode string, modeSet bool, allow string) (Policy, error) {
	entries, err := parseAllow(allow)
	if err != nil {
		return nil, err
	}
	if !modeSet {
		mode = "open"
	}
	switch mode {
	case "open":
		return Open{}, nil
	case "public":
		p := &Public{Entries: entries}
		for _, e := range entries {
			if e.Prefix.IsValid() {
				p.Allow = append(p.Allow, e.Prefix)
			} else {
				p.AllowEndpoints = append(p.AllowEndpoints, e.Endpoint)
			}
		}
		return p, nil
	}
	return nil, fmt.Errorf("%s must be open or public, not %q", ModeVar, mode)
}

func Describe(p Policy) (message, allow string, public bool) {
	policy, ok := p.(*Public)
	if !ok {
		return "tenant egress policy: " + celldModeVar + "=open (Worker egress is not policed)", "", false
	}
	list := make([]string, len(policy.Entries))
	for i, e := range policy.Entries {
		list[i] = e.String()
	}
	return "tenant egress policy: " + celldModeVar + "=public", strings.Join(list, ","), true
}

const OpenWithAllow = celldAllowVar + " is set but " + celldModeVar + " is open: Worker egress is not policed"

func Warnings(p Policy) []string {
	policy, ok := p.(*Public)
	if !ok {
		return nil
	}
	loopback := []netip.Addr{netip.MustParseAddr("127.0.0.1"), netip.IPv6Loopback()}
	metadata := netip.MustParseAddr("169.254.169.254")
	var warnings []string
	for _, e := range policy.Entries {
		prefix := e.Prefix
		switch {
		case !prefix.IsValid() && !e.Endpoint.isAddr():
			warnings = append(warnings, fmt.Sprintf("%s entry %s is a host name: it applies to connect() and WebSockets only; "+
				"fetch() matches a host:port entry only for an IP-literal URL, so write the address", celldAllowVar, e))
		case !prefix.IsValid():
		case prefix.Bits() == 0:
			family := "IPv6"
			if prefix.Addr().Is4() {
				family = "IPv4"
			}
			warnings = append(warnings, fmt.Sprintf("%s entry %s admits every %s address: the policy is off for that family", celldAllowVar, e, family))
		case prefix.Contains(loopback[0]) || prefix.Contains(loopback[1]):
			warnings = append(warnings, fmt.Sprintf("%s entry %s admits every port of the loopback, the node's internal listener "+
				"included; list ip:port entries instead", celldAllowVar, e))
		case prefix.Contains(metadata):
			warnings = append(warnings, fmt.Sprintf("%s entry %s admits the cloud metadata address 169.254.169.254", celldAllowVar, e))
		}
	}
	return warnings
}

type Entry struct {
	Prefix   netip.Prefix
	Endpoint Endpoint
	shown    string
}

func (e Entry) String() string { return e.shown }

func parseAllow(value string) ([]Entry, error) {
	if strings.TrimSpace(value) == "" {
		return nil, nil
	}
	var entries []Entry
	for _, text := range strings.Split(value, ",") {
		text = strings.TrimSpace(text)
		if text == "" {
			return nil, fmt.Errorf("%s has an empty entry; remove the stray comma", AllowVar)
		}
		e, err := parseEntry(text)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", AllowVar, err)
		}
		entries = append(entries, e)
	}
	return entries, nil
}

func parseIP(text string) (netip.Addr, bool) {
	addr, err := netip.ParseAddr(text)
	return addr, err == nil && addr.Zone() == ""
}

func digits(text string, bits int) (uint64, bool) {
	if text == "" || strings.TrimLeft(text, "0123456789") != "" {
		return 0, false
	}
	n, err := strconv.ParseUint(text, 10, bits)
	return n, err == nil
}

func parseEntry(text string) (Entry, error) {
	if strings.Contains(text, "://") {
		return Entry{}, fmt.Errorf("%q is a URL; write `host:port` or a CIDR", text)
	}
	if strings.Contains(text, "/") {
		return parseCIDR(text)
	}
	if addr, ok := parseIP(text); ok {
		prefix := netip.PrefixFrom(addr, addr.BitLen())
		return Entry{Prefix: prefix, shown: prefix.String()}, nil
	}
	host, port, err := splitHostPort(text)
	if err != nil {
		return Entry{}, err
	}
	if addr, ok := parseIP(host); ok {
		return Entry{Endpoint: Endpoint{Host: addr.String(), Port: port}, shown: netip.AddrPortFrom(addr, port).String()}, nil
	}
	valid := host != "" && len(host) <= 253
	for i := 0; valid && i < len(host); i++ {
		c := host[i]
		valid = c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '.' || c == '_'
	}
	if !valid {
		return Entry{}, fmt.Errorf("%q is not `host:port`: %q is not a host (an IP address, or a name of ASCII letters, "+
			"digits, `-`, `_` and `.`; write an IDN in its xn-- form)", text, host)
	}
	if endsInANumber(host) {
		return Entry{}, fmt.Errorf("%q is not `host:port`: %q reads as a number, not a name; write an IPv4 address as four "+
			"plain decimal parts", text, host)
	}
	name := strings.ToLower(host)
	return Entry{Endpoint: Endpoint{Host: strings.TrimSuffix(name, "."), Port: port}, shown: fmt.Sprintf("%s:%d", name, port)}, nil
}

func parseCIDR(text string) (Entry, error) {
	addrText, bitsText, _ := strings.Cut(text, "/")
	addr, ok := parseIP(addrText)
	if !ok {
		return Entry{}, fmt.Errorf("%q is not a CIDR: %q is not an IP address", text, addrText)
	}
	bits, ok := digits(bitsText, 8)
	if !ok {
		return Entry{}, fmt.Errorf("%q is not a CIDR: %q is not a prefix length", text, bitsText)
	}
	if int(bits) > addr.BitLen() {
		return Entry{}, fmt.Errorf("%q is not a CIDR: /%d exceeds /%d", text, bits, addr.BitLen())
	}
	prefix := netip.PrefixFrom(addr, int(bits))
	if network := prefix.Masked(); network != prefix {
		return Entry{}, fmt.Errorf("%q is not a CIDR: host bits are set; write %s for the subnet or %s/%d for the one host",
			text, network, addr, addr.BitLen())
	}
	return Entry{Prefix: prefix, shown: prefix.String()}, nil
}

func parsePort(entry, text string) (uint16, error) {
	port, ok := digits(text, 16)
	if !ok {
		return 0, fmt.Errorf("%q is not `host:port`: %q is not a port", entry, text)
	}
	if port == 0 {
		return 0, fmt.Errorf("%q is not `host:port`: the port must not be 0", entry)
	}
	return uint16(port), nil
}

func splitHostPort(text string) (string, uint16, error) {
	if rest, ok := strings.CutPrefix(text, "["); ok {
		host, portText, ok := strings.Cut(rest, "]:")
		if !ok {
			return "", 0, fmt.Errorf("%q is not `host:port`: a bracketed host needs `]:port`", text)
		}
		if addr, ok := parseIP(host); !ok || !addr.Is6() {
			return "", 0, fmt.Errorf("%q is not `host:port`: only an IPv6 address goes in brackets", text)
		}
		port, err := parsePort(text, portText)
		return host, port, err
	}
	i := strings.LastIndexByte(text, ':')
	if i < 0 {
		return "", 0, fmt.Errorf("%q is not `host:port`: a host name entry needs a port", text)
	}
	host, portText := text[:i], text[i+1:]
	if strings.Contains(host, ":") {
		return "", 0, fmt.Errorf("%q is not `host:port`: bracket an IPv6 host (`[%s]:port`)", text, host)
	}
	port, err := parsePort(text, portText)
	return host, port, err
}

func endsInANumber(host string) bool {
	host = strings.TrimSuffix(host, ".")
	last := host[strings.LastIndexByte(host, '.')+1:]
	if last != "" && strings.TrimLeft(last, "0123456789") == "" {
		return true
	}
	if rest, ok := strings.CutPrefix(last, "0x"); ok {
		return strings.Trim(rest, "0123456789abcdefABCDEF") == ""
	}
	if rest, ok := strings.CutPrefix(last, "0X"); ok {
		return strings.Trim(rest, "0123456789abcdefABCDEF") == ""
	}
	return false
}
