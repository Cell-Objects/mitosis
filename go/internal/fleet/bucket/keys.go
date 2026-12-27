package bucket

import (
	"fmt"
	"strings"
	"unicode/utf8"
)

const emptySegment = "%"

const upperHex = "0123456789ABCDEF"

func mustEncode(b byte) bool {
	if b < 0x20 || b >= 0x7f {
		return true
	}
	switch b {
	case '/', '\\', '{', '^', '}', '%', '`', ']', '"', '>', '[', '~', '<', '#', '|', '*', '?':
		return true
	}
	return false
}

func EncodeSegment(segment string) string {
	switch segment {
	case ".":
		return "%2E"
	case "..":
		return "%2E%2E"
	}
	clean := true
	for i := 0; i < len(segment); i++ {
		if mustEncode(segment[i]) {
			clean = false
			break
		}
	}
	if clean {
		return segment
	}
	var b strings.Builder
	b.Grow(len(segment) + 8)
	for i := 0; i < len(segment); i++ {
		c := segment[i]
		if mustEncode(c) {
			b.WriteByte('%')
			b.WriteByte(upperHex[c>>4])
			b.WriteByte(upperHex[c&0xf])
		} else {
			b.WriteByte(c)
		}
	}
	return b.String()
}

func CoordPath(key string) string {
	if isPlainPath(key) {
		return key
	}
	parts := strings.Split(key, "/")
	out := parts[:0]
	for _, part := range parts {
		if part == "" {
			continue
		}
		out = append(out, EncodeSegment(part))
	}
	return strings.Join(out, "/")
}

func isPlainPath(key string) bool {
	if key == "" {
		return true
	}
	start := 0
	for i := 0; i <= len(key); i++ {
		if i == len(key) || key[i] == '/' {
			segment := key[start:i]
			if segment == "" || segment == "." || segment == ".." {
				return false
			}
			start = i + 1
			continue
		}
		if mustEncode(key[i]) {
			return false
		}
	}
	return true
}

const maxStored = 1024

func blobPath(prefix, key string) string {
	var out []string
	for _, segment := range strings.Split(prefix, "/") {
		if segment != "" {
			out = append(out, EncodeSegment(segment))
		}
	}
	if key != "" {
		for _, segment := range strings.Split(key, "/") {
			if segment == "" {
				out = append(out, emptySegment)
			} else {
				out = append(out, EncodeSegment(segment))
			}
		}
	}
	return strings.Join(out, "/")
}

func ListedKey(prefix, location string) (string, error) {
	rest := strings.TrimPrefix(location, prefix)
	segments := strings.Split(rest, "/")
	for i, segment := range segments {
		if segment == emptySegment {
			segments[i] = ""
			continue
		}
		decoded := percentDecode(segment)
		if !utf8.ValidString(decoded) {
			return "", &Error{
				Kind: KindInvalidKey,
				Op:   "list",
				Key:  location,
				Err:  fmt.Errorf("the key is not UTF-8"),
			}
		}
		segments[i] = decoded
	}
	return strings.Join(segments, "/"), nil
}

func percentDecode(s string) string {
	if !strings.Contains(s, "%") {
		return s
	}
	out := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '%' && i+2 < len(s) {
			hi, okHi := unhex(s[i+1])
			lo, okLo := unhex(s[i+2])
			if okHi && okLo {
				out = append(out, hi<<4|lo)
				i += 2
				continue
			}
		}
		out = append(out, s[i])
	}
	return string(out)
}

func unhex(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true
	}
	return 0, false
}

func ValidatePrefix(prefix string) error {
	for _, c := range prefix {
		ok := c < 0x80 && (c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' ||
			strings.ContainsRune("-_./", c))
		if !ok {
			return &Error{
				Kind: KindConfig,
				Op:   "open",
				Err:  fmt.Errorf("bucket prefix accepts only letters, digits and -_./: %q", prefix),
			}
		}
	}
	for _, segment := range strings.Split(prefix, "/") {
		if segment == "." || segment == ".." {
			return &Error{
				Kind: KindConfig,
				Op:   "open",
				Err:  fmt.Errorf("bucket prefix accepts no . or .. segment: %q", prefix),
			}
		}
	}
	return nil
}
