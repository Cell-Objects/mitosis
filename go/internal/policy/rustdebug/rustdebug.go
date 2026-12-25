package rustdebug

import (
	"strconv"
	"strings"
	"unicode"
)

func String(text string) string {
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
