package shown

import (
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"unicode"
)

const redacted = "[redacted]"

var escapedSlash = regexp.MustCompile(`\\+/`)

func Addresses(text string) string {
	if strings.Contains(text, `:\`) {
		text = escapedSlash.ReplaceAllString(text, "/")
	}
	if !strings.Contains(text, "//") && !strings.Contains(text, "?") && !strings.Contains(text, "#") {
		return text
	}
	if !strings.ContainsFunc(text, isSpace) && (text[0] == '/' || startsWithScheme(text)) {
		return token(text)
	}
	var out strings.Builder
	for text != "" {
		end := tokenEnd(text)
		out.WriteString(token(text[:end]))
		if end < len(text) {
			out.WriteByte(text[end])
			end++
		}
		text = text[end:]
	}
	return out.String()
}

func Site(u *url.URL) string {
	return (&url.URL{Scheme: u.Scheme, Host: u.Host}).String()
}

func Commands(r rune) bool {
	return unicode.In(r, unicode.Cc, unicode.Zl, unicode.Zp, unicode.Bidi_Control)
}

func Line(text string) string {
	if strings.IndexFunc(text, Commands) < 0 {
		return text
	}
	var out strings.Builder
	for _, r := range text {
		if !Commands(r) {
			out.WriteRune(r)
			continue
		}
		quoted := strconv.QuoteRune(r)
		out.WriteString(quoted[1 : len(quoted)-1])
	}
	return out.String()
}

func isSpace(r rune) bool { return r <= ' ' || r == 0x7f }

func startsWithScheme(text string) bool {
	at := strings.Index(text, "://")
	return at > 0 && schemeStart(text, at) == 0
}

func schemeStart(text string, at int) int {
	for at > 0 {
		c := text[at-1]
		if (c|0x20 < 'a' || c|0x20 > 'z') && (c < '0' || c > '9') && c != '+' && c != '-' && c != '.' {
			break
		}
		at--
	}
	return at
}

func tokenEnd(text string) int {
	for i := range len(text) {
		switch c := text[i]; {
		case c <= ' ', c == 0x7f, c == '<', c == '>', c == '"' && (i == 0 || text[i-1] != '\\'):
			return i
		}
	}
	return len(text)
}

func token(text string) string {
	query := strings.IndexByte(text, '?')
	var out strings.Builder
	for {
		start := strings.Index(text, "://")
		if start < 0 || query >= 0 && query < start {
			out.WriteString(withoutScheme(text, query))
			return out.String()
		}
		start += len("://")
		next := strings.Index(text[start:], "://")
		if next < 0 || strings.ContainsAny(text[start:start+next], "?#") {
			out.WriteString(text[:start] + address(text[start:]))
			return out.String()
		}
		next = max(schemeStart(text, start+next), start)
		out.WriteString(text[:start] + address(text[start:next]))
		text, query = text[next:], query-next
	}
}

func pathStart(text string) int {
	at := strings.IndexAny(text, "/?#")
	if at < 0 || text[at] != '/' || at > 0 && strings.IndexByte("'\"`([{=,:", text[at-1]) < 0 {
		return -1
	}
	return at
}

func withoutScheme(text string, query int) string {
	switch start := pathStart(text); {
	case start >= 0 && strings.HasPrefix(text[start:], "//"):
		return text[:start+2] + address(text[start+2:])
	case start >= 0:
		text, tail := punctuation(text)
		path, rest := cut(text, "?#")
		return path + after(rest) + tail
	case query < 0 || placeholder(text, query) || !strings.Contains(text[query:], "="):
		return text
	}
	values, tail := punctuation(text[query:])
	return text[:query] + after(values) + tail
}

func placeholder(text string, query int) bool {
	next := strings.TrimLeft(text[query+1:], "0123456789")
	return strings.HasSuffix(text[:query], "=") && (next == "" || strings.IndexByte(",);", next[0]) >= 0)
}

func address(text string) string {
	text, tail := punctuation(text)
	host, rest := cut(text, "/?#")
	if i := strings.LastIndexByte(host, '@'); i >= 0 {
		host = redacted + host[i:]
	} else if !portIsNumber(host) {
		return redacted + tail
	}
	path, rest := cut(rest, "?#")
	return host + path + after(rest) + tail
}

func cut(text, characters string) (before, from string) {
	if i := strings.IndexAny(text, characters); i >= 0 {
		return text[:i], text[i:]
	}
	return text, ""
}

func portIsNumber(host string) bool {
	i := strings.LastIndexByte(host, ':')
	if i < 0 || strings.Contains(host[i:], "]") {
		return true
	}
	return strings.Trim(host[i+1:], "0123456789") == ""
}

func after(text string) string {
	query, fragment, hasFragment := strings.Cut(text, "#")
	if values, ok := strings.CutPrefix(query, "?"); ok {
		pairs := strings.Split(values, "&")
		for i, pair := range pairs {
			name, value, _ := strings.Cut(pair, "=")
			switch {
			case pair == "":
			case strings.Trim(value, "=") == "":
				pairs[i] = redacted
			default:
				pairs[i] = name + "=" + redacted
			}
		}
		query = "?" + strings.Join(pairs, "&")
	}
	switch {
	case !hasFragment:
		return query
	case fragment == "":
		return query + "#"
	}
	return query + "#" + redacted
}

func punctuation(text string) (address, tail string) {
	address = strings.TrimRight(text, "),.;:!\"'`\\}|\u2026")
	address = withoutPlace(address)
	return address, text[len(address):]
}

func withoutPlace(address string) string {
	rest := address
	for range 2 {
		before := strings.TrimRight(rest, "0123456789")
		if before == rest || !strings.HasSuffix(before, ":") {
			return address
		}
		rest = strings.TrimSuffix(before, ":")
	}
	if !strings.Contains(rest, "?") {
		return address
	}
	return rest
}
