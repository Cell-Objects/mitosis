package deploy

import (
	"path/filepath"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

func quoted(text string) string {
	var out strings.Builder
	out.WriteByte('"')
	for _, r := range text {
		switch {
		case r == 0:
			out.WriteString(`\0`)
		case r == '\t':
			out.WriteString(`\t`)
		case r == '\r':
			out.WriteString(`\r`)
		case r == '\n':
			out.WriteString(`\n`)
		case r == '\\' || r == '"':
			out.WriteByte('\\')
			out.WriteRune(r)
		case unicode.IsPrint(r) && !unicode.In(r, unicode.Mn, unicode.Me, unicode.Other_Grapheme_Extend):
			out.WriteRune(r)
		default:
			out.WriteString(`\u{` + strconv.FormatInt(int64(r), 16) + `}`)
		}
	}
	out.WriteByte('"')
	return out.String()
}

func joinPath(base, name string) string {
	if base == "" || strings.HasPrefix(name, "/") {
		return name
	}
	if strings.HasSuffix(base, "/") {
		return base + name
	}
	return base + "/" + name
}

func parentPath(path string) string {
	path = trimPathEnd(path)
	slash := strings.LastIndexByte(path, '/')
	if slash < 0 {
		return ""
	}
	if parent := trimPathEnd(path[:slash]); parent != "" {
		return parent
	}
	return "/"
}

func trimPathEnd(path string) string {
	for {
		switch {
		case strings.HasSuffix(path, "/"):
			path = path[:len(path)-1]
		case strings.HasSuffix(path, "/."):
			path = path[:len(path)-2]
		default:
			return path
		}
	}
}

func pathExtension(path string) string {
	name := filepath.Base(path)
	dot := strings.LastIndexByte(name, '.')
	if dot <= 0 {
		return ""
	}
	return name[dot+1:]
}

func lossyText(raw []byte) string {
	if utf8.Valid(raw) {
		return string(raw)
	}
	return strings.ToValidUTF8(string(raw), "�")
}
