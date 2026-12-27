package reply

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	plainText = "text/plain; charset=utf-8"
	jsonText  = "application/json"
)

func ContentType(body []byte) string {
	for _, b := range body {
		switch b {
		case ' ', '\t', '\n', '\r', '\f':
			continue
		case '{', '[':
			if json.Valid(body) {
				return jsonText
			}
		}
		break
	}
	return plainText
}

func Header(body []byte) http.Header {
	return http.Header{"Content-Type": {ContentType(body)}, "Content-Length": {strconv.Itoa(len(body))}}
}

type words string

type Text struct{ text string }

func Fixed(sentence words) Text { return Text{string(sentence)} }

func (t Text) Numbered(hi, lo uint64) Text {
	return Text{fmt.Sprintf("%s (request_id %016x%016x)", t.text, hi, lo)}
}

func (t Text) Lasting(d time.Duration) Text { return Text{t.text + " " + d.String()} }

func (t Text) String() string { return t.text }

func Write(w http.ResponseWriter, status int, text Text) { WriteWords(w, status, text.text) }

func WriteWords(w http.ResponseWriter, status int, body string) {
	for name, values := range Header([]byte(body)) {
		w.Header()[name] = values
	}
	if status == http.StatusNoContent {
		w.Header().Del("Content-Length")
	}
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

func Forwards(name string, head bool, status int) bool {
	switch strings.ToLower(name) {
	case "connection", "transfer-encoding":
		return false
	case "content-length":
		return head && status >= 200 && status != http.StatusNoContent
	}
	return true
}

func ValidName(name string) bool {
	for i := 0; i < len(name); i++ {
		c := name[i]
		letter := c|0x20 >= 'a' && c|0x20 <= 'z' || c >= '0' && c <= '9'
		if !letter && strings.IndexByte("!#$%&'*+-.^_`|~", c) < 0 {
			return false
		}
	}
	return name != ""
}

func ValidValue(value string) bool {
	for i := 0; i < len(value); i++ {
		if b := value[i]; b < 0x20 && b != '\t' || b == 0x7f {
			return false
		}
	}
	return true
}

func BodyAllowed(method string, status int) bool {
	return method != http.MethodHead && status >= 200 && status != http.StatusNoContent && status != http.StatusNotModified
}
