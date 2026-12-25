package weburl

import (
	"errors"
	"fmt"
	"net/netip"
	"strconv"
	"strings"
	"unicode/utf8"

	"golang.org/x/net/idna"
)

var ErrInvalid = errors.New("invalid URL")

const maxLen = 65534

type URL struct {
	Scheme         string
	User, Password string
	Host           string
	Port           uint16
	Path           string
	Query          string
	HasQuery       bool
	Fragment       string
	HasFragment    bool
	opaque         string
}

var defaultPorts = map[string]uint16{"http": 80, "https": 443, "ws": 80, "wss": 443, "ftp": 21}

func (u *URL) HasHost() bool { return u.opaque == "" }

func (u *URL) IsHTTP() bool { return u.Scheme == "http" || u.Scheme == "https" }

func (u *URL) Authority() string {
	if u.Port == defaultPorts[u.Scheme] {
		return u.Host
	}
	return u.Host + ":" + strconv.Itoa(int(u.Port))
}

func (u *URL) Hostname() string {
	return strings.TrimSuffix(strings.TrimPrefix(u.Host, "["), "]")
}

func (u *URL) Target() string {
	if u.HasQuery {
		return u.Path + "?" + u.Query
	}
	return u.Path
}

func (u *URL) WithoutUser() *URL {
	c := *u
	c.User, c.Password = "", ""
	return &c
}

func (u *URL) WithoutFragment() *URL {
	c := *u
	c.Fragment, c.HasFragment = "", false
	return &c
}

func (u *URL) String() string {
	if u.opaque != "" {
		return u.opaque
	}
	var b strings.Builder
	b.WriteString(u.Scheme)
	b.WriteString("://")
	if u.User != "" || u.Password != "" {
		b.WriteString(u.User)
		if u.Password != "" {
			b.WriteByte(':')
			b.WriteString(u.Password)
		}
		b.WriteByte('@')
	}
	b.WriteString(u.Authority())
	b.WriteString(u.Target())
	if u.HasFragment {
		b.WriteByte('#')
		b.WriteString(u.Fragment)
	}
	return b.String()
}

func (u *URL) Requestable() bool {
	s := u.String()
	if len(s) > maxLen || u.Scheme == "file" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] <= ' ' || s[i] >= 0x7f {
			return false
		}
	}
	return true
}

func Parse(input string) (*URL, error) { return parse(input, nil) }

func (u *URL) Join(input string) (*URL, error) { return parse(input, u) }

func parse(input string, base *URL) (*URL, error) {
	input = strings.ToValidUTF8(input, "�")
	input = strings.TrimFunc(input, func(r rune) bool { return r <= ' ' })
	input = strings.Map(func(r rune) rune {
		if r == '\t' || r == '\n' || r == '\r' {
			return -1
		}
		return r
	}, input)

	scheme, rest, ok := cutScheme(input)
	if !ok {
		if base == nil || base.opaque != "" {
			return nil, ErrInvalid
		}
		return base.relative(input)
	}
	if _, special := defaultPorts[scheme]; !special {
		return &URL{Scheme: scheme, opaque: scheme + ":" + encode(rest, controlSet)}, nil
	}
	if base != nil && base.Scheme == scheme && !startsDoubleSlash(rest) {
		return base.relative(rest)
	}
	return authority(scheme, strings.TrimLeft(rest, `/\`))
}

func cutScheme(s string) (scheme, rest string, ok bool) {
	for i := 0; i < len(s); i++ {
		c := s[i] | 0x20
		switch {
		case c >= 'a' && c <= 'z':
		case i > 0 && (s[i] >= '0' && s[i] <= '9' || s[i] == '+' || s[i] == '-' || s[i] == '.'):
		case i > 0 && s[i] == ':':
			return strings.ToLower(s[:i]), s[i+1:], true
		default:
			return "", "", false
		}
	}
	return "", "", false
}

func isSlash(c byte) bool { return c == '/' || c == '\\' }

func startsDoubleSlash(s string) bool { return len(s) >= 2 && isSlash(s[0]) && isSlash(s[1]) }

func (u *URL) relative(rest string) (*URL, error) {
	next := u.WithoutFragment()
	switch {
	case startsDoubleSlash(rest):
		return authority(u.Scheme, rest[2:])
	case rest == "" || rest[0] == '#':
		next.setTail(rest)
	case rest[0] == '?':
		next.Query, next.HasQuery = "", false
		next.setTail(rest)
	default:
		next.Query, next.HasQuery = "", false
		path, tail := cutPath(rest)
		if !isSlash(path[0]) {
			path = u.Path[:strings.LastIndexByte(u.Path, '/')+1] + path
		}
		next.Path = cleanPath(path)
		next.setTail(tail)
	}
	return next, nil
}

func authority(scheme, rest string) (*URL, error) {
	end := strings.IndexAny(rest, `/\?#`)
	if end < 0 {
		end = len(rest)
	}
	u := &URL{Scheme: scheme, Port: defaultPorts[scheme]}
	auth, rest := rest[:end], rest[end:]
	if at := strings.LastIndexByte(auth, '@'); at >= 0 {
		user, password, _ := strings.Cut(auth[:at], ":")
		u.User, u.Password = encode(user, userinfoSet), encode(password, userinfoSet)
		auth = auth[at+1:]
	}
	host, port := auth, ""
	if i := strings.LastIndexByte(auth, ':'); i > strings.LastIndexByte(auth, ']') {
		host, port = auth[:i], auth[i+1:]
	}
	if port != "" {
		n := 0
		for i := 0; i < len(port); i++ {
			if port[i] < '0' || port[i] > '9' {
				return nil, fmt.Errorf("%w: port", ErrInvalid)
			}
			if n = n*10 + int(port[i]-'0'); n > 65535 {
				return nil, fmt.Errorf("%w: port", ErrInvalid)
			}
		}
		u.Port = uint16(n)
	}
	var err error
	if u.Host, err = parseHost(host); err != nil {
		return nil, err
	}
	path, tail := cutPath(rest)
	u.Path = cleanPath(path)
	u.setTail(tail)
	return u, nil
}

func cutPath(s string) (path, tail string) {
	if i := strings.IndexAny(s, "?#"); i >= 0 {
		return s[:i], s[i:]
	}
	return s, ""
}

func (u *URL) setTail(tail string) {
	tail, fragment, hasFragment := strings.Cut(tail, "#")
	if hasFragment {
		u.Fragment, u.HasFragment = encode(fragment, fragmentSet), true
	}
	if strings.HasPrefix(tail, "?") {
		u.Query, u.HasQuery = encode(tail[1:], querySet), true
	}
}

func cleanPath(path string) string {
	path = strings.ReplaceAll(path, `\`, "/")
	path = strings.TrimPrefix(path, "/")
	var out []string
	segments := strings.Split(path, "/")
	for i, segment := range segments {
		last := i == len(segments)-1
		switch strings.ReplaceAll(strings.ToLower(segment), "%2e", ".") {
		case ".":
			if last {
				out = append(out, "")
			}
		case "..":
			if len(out) > 0 {
				out = out[:len(out)-1]
			}
			if last {
				out = append(out, "")
			}
		default:
			out = append(out, encode(segment, pathSet))
		}
	}
	return "/" + strings.Join(out, "/")
}

const (
	controlSet  = ""
	fragmentSet = " \"<>`"
	querySet    = " \"#<>'"
	pathSet     = " \"#<>?`{}"
	userinfoSet = pathSet + "/:;=@[\\]^|"
)

func encode(s, set string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < ' ' || c >= 0x7f || strings.IndexByte(set, c) >= 0 {
			fmt.Fprintf(&b, "%%%02X", c)
		} else {
			b.WriteByte(c)
		}
	}
	return b.String()
}

func Decode(s string) string {
	if strings.IndexByte(s, '%') < 0 {
		return s
	}
	out := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '%' && i+2 < len(s) {
			if n, err := strconv.ParseUint(s[i+1:i+3], 16, 8); err == nil {
				out = append(out, byte(n))
				i += 2
				continue
			}
		}
		out = append(out, s[i])
	}
	return string(out)
}

var domains = idna.New(
	idna.MapForLookup(),
	idna.Transitional(false),
	idna.StrictDomainName(false),
	idna.CheckHyphens(false),
	idna.CheckJoiners(true),
	idna.BidiRule(),
	idna.VerifyDNSLength(false),
)

func parseHost(host string) (string, error) {
	if strings.HasPrefix(host, "[") {
		if !strings.HasSuffix(host, "]") {
			return "", fmt.Errorf("%w: host", ErrInvalid)
		}
		addr, err := netip.ParseAddr(host[1 : len(host)-1])
		if err != nil || !addr.Is6() || addr.Zone() != "" {
			return "", fmt.Errorf("%w: IPv6 address", ErrInvalid)
		}
		return "[" + formatIPv6(addr.As16()) + "]", nil
	}
	domain := Decode(host)
	if !utf8.ValidString(domain) {
		return "", fmt.Errorf("%w: host", ErrInvalid)
	}
	domain, err := domains.ToASCII(domain)
	if err != nil || domain == "" {
		return "", fmt.Errorf("%w: host", ErrInvalid)
	}
	for i := 0; i < len(domain); i++ {
		if c := domain[i]; c <= ' ' || c >= 0x7f || strings.IndexByte("#/:<>?@[\\]^|%", c) >= 0 {
			return "", fmt.Errorf("%w: host", ErrInvalid)
		}
	}
	if !endsInNumber(domain) {
		return domain, nil
	}
	return parseIPv4(domain)
}

func endsInNumber(host string) bool {
	parts := strings.Split(strings.TrimSuffix(host, "."), ".")
	last := parts[len(parts)-1]
	if last == "" {
		return false
	}
	if strings.Trim(last, "0123456789") == "" {
		return true
	}
	_, err := ipv4Number(last)
	return err == nil
}

func ipv4Number(s string) (uint64, error) {
	base := 10
	switch {
	case s == "":
		return 0, ErrInvalid
	case strings.HasPrefix(s, "0x") || strings.HasPrefix(s, "0X"):
		base, s = 16, s[2:]
	case len(s) > 1 && s[0] == '0':
		base, s = 8, s[1:]
	}
	if s == "" {
		return 0, nil
	}
	if s[0] == '+' || s[0] == '-' || s[0] == '_' {
		return 0, ErrInvalid
	}
	return strconv.ParseUint(s, base, 64)
}

func parseIPv4(host string) (string, error) {
	bad := fmt.Errorf("%w: IPv4 address", ErrInvalid)
	parts := strings.Split(strings.TrimSuffix(host, "."), ".")
	if len(parts) > 4 {
		return "", bad
	}
	var addr uint64
	for i, part := range parts {
		n, err := ipv4Number(part)
		if err != nil {
			return "", bad
		}
		if i == len(parts)-1 {
			if n >= 1<<(8*uint(5-len(parts))) {
				return "", bad
			}
			addr += n
		} else {
			if n > 255 {
				return "", bad
			}
			addr += n << (8 * uint(3-i))
		}
	}
	return netip.AddrFrom4([4]byte{byte(addr >> 24), byte(addr >> 16), byte(addr >> 8), byte(addr)}).String(), nil
}

func formatIPv6(a [16]byte) string {
	var groups [8]uint16
	for i := range groups {
		groups[i] = uint16(a[2*i])<<8 | uint16(a[2*i+1])
	}
	start, length := -1, 1
	for i := 0; i < 8; i++ {
		j := i
		for j < 8 && groups[j] == 0 {
			j++
		}
		if j-i > length {
			start, length = i, j-i
		}
		if j > i {
			i = j
		}
	}
	var b strings.Builder
	for i := 0; i < 8; i++ {
		if i == start {
			b.WriteString("::")
			i += length - 1
			continue
		}
		if i > 0 && i != start+length {
			b.WriteByte(':')
		}
		b.WriteString(strconv.FormatUint(uint64(groups[i]), 16))
	}
	return b.String()
}
