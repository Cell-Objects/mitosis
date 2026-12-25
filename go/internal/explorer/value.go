package explorer

import (
	"encoding/hex"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/Cell-Objects/mitosis-go/go/internal/explorer/v8value"
)

type Kind string

const (
	Integer Kind = "integer"
	Real    Kind = "real"
	Text    Kind = "text"
	Blob    Kind = "blob"
	JS      Kind = "js"
)

type Value struct {
	Type  Kind   `json:"type"`
	Value string `json:"value"`
	Bytes int64  `json:"bytes,omitempty"`
	Cut   bool   `json:"cut,omitempty"`
}

type stored struct {
	kind  string
	size  int64
	value any
}

func (s stored) shown(most, blob int) *Value {
	switch value := s.value.(type) {
	case int64:
		return &Value{Type: Integer, Value: strconv.FormatInt(value, 10)}
	case float64:
		return &Value{Type: Real, Value: realText(value)}
	case []byte:
		if s.kind == "blob" {
			body := value[:min(len(value), blob)]
			return s.whole(Blob, hex.EncodeToString(body), int64(len(body)) < s.size)
		}
		body := value
		for most = min(most, len(body)); most > 0 && most < len(body) && !utf8.RuneStart(body[most]); {
			most--
		}
		return s.whole(Text, strings.ToValidUTF8(string(body[:most]), "\uFFFD"), int64(most) < s.size)
	}
	switch s.kind {
	case "text":
		return s.whole(Text, "", s.size > 0)
	case "blob":
		return s.whole(Blob, "", s.size > 0)
	}
	return nil
}

func (s stored) whole(kind Kind, text string, cut bool) *Value {
	if !cut {
		return &Value{Type: kind, Value: text}
	}
	return &Value{Type: kind, Value: text, Bytes: s.size, Cut: true}
}

func (s stored) entry(most, blob int) *Value {
	body, ok := s.value.([]byte)
	switch {
	case ok && s.kind == "blob":
		if text, cut, ok := v8value.Text(body, most); ok {
			return s.whole(JS, text, cut)
		}
	case s.kind == "text":
		value := s.shown(most, blob)
		value.Type = JS
		return value
	}
	return s.shown(most, blob)
}

func realText(value float64) string {
	switch {
	case math.IsInf(value, 1):
		return "Infinity"
	case math.IsInf(value, -1):
		return "-Infinity"
	}
	return strconv.FormatFloat(value, 'g', -1, 64)
}
