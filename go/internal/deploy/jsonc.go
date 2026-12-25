package deploy

import (
	"bytes"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

func stripJSONC(source string) string {
	out := make([]byte, 0, len(source))
	inString, escaped := false, false
	for i := 0; i < len(source); i++ {
		c := source[i]
		if inString {
			out = append(out, c)
			switch {
			case escaped:
				escaped = false
			case c == '\\':
				escaped = true
			case c == '"':
				inString = false
			}
			continue
		}
		next := byte(0)
		if i+1 < len(source) {
			next = source[i+1]
		}
		switch {
		case c == '"':
			inString = true
			out = append(out, c)
		case c == '/' && next == '/':
			end := strings.IndexByte(source[i:], '\n')
			if end < 0 {
				return string(out)
			}
			out = append(out, '\n')
			i += end
		case c == '/' && next == '*':
			end := strings.Index(source[i+2:], "*/")
			if end < 0 {
				return string(out)
			}
			i += 2 + end + 1
		case c == '}' || c == ']':
			trimmed := len(bytes.TrimRightFunc(out, unicode.IsSpace))
			if trimmed > 0 && out[trimmed-1] == ',' {
				out = slices.Delete(out, trimmed-1, trimmed)
			}
			out = append(out, c)
		default:
			out = append(out, c)
		}
	}
	return string(out)
}

const maxConfigDepth = 127

func parseJSON(text []byte) (any, error) {
	if !utf8.Valid(text) {
		return nil, errors.New("invalid UTF-8")
	}
	decoder := json.NewDecoder(bytes.NewReader(text))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		if outcome.Ended(err) {
			return nil, errors.New("the document is empty")
		}
		return nil, err
	}
	if _, err := decoder.Token(); !outcome.Ended(err) {
		return nil, errors.New("trailing characters after the document")
	}
	if hasLoneSurrogate(text) {
		return nil, errors.New("lone surrogate in a string escape")
	}
	return value, checkValue(value, 0)
}

func checkValue(value any, depth int) error {
	switch value := value.(type) {
	case json.Number:
		if _, err := strconv.ParseFloat(value.String(), 64); err != nil {
			return errors.New("number out of range")
		}
	case []any:
		if depth == maxConfigDepth {
			return errors.New("recursion limit exceeded")
		}
		for _, element := range value {
			if err := checkValue(element, depth+1); err != nil {
				return err
			}
		}
	case map[string]any:
		if depth == maxConfigDepth {
			return errors.New("recursion limit exceeded")
		}
		for _, element := range value {
			if err := checkValue(element, depth+1); err != nil {
				return err
			}
		}
	}
	return nil
}

func hasLoneSurrogate(text []byte) bool {
	unit := func(at int) (uint64, bool) {
		if at+6 > len(text) || text[at] != '\\' || text[at+1] != 'u' {
			return 0, false
		}
		value, err := strconv.ParseUint(string(text[at+2:at+6]), 16, 16)
		return value, err == nil
	}
	for i := 0; i < len(text); i++ {
		if text[i] != '\\' {
			continue
		}
		first, ok := unit(i)
		if !ok {
			i++
			continue
		}
		i += 5
		if first < 0xd800 || first > 0xdfff {
			continue
		}
		second, ok := unit(i + 1)
		if first > 0xdbff || !ok || second < 0xdc00 || second > 0xdfff {
			return true
		}
		i += 6
	}
	return false
}

func member(value any, key string) (any, bool) {
	object, _ := value.(map[string]any)
	found, ok := object[key]
	return found, ok
}

func textMember(value any, key string) (string, bool) {
	found, _ := member(value, key)
	text, ok := found.(string)
	return text, ok
}

func asUint(value any) (uint64, bool) {
	number, ok := value.(json.Number)
	if !ok {
		return 0, false
	}
	parsed, err := strconv.ParseUint(number.String(), 10, 64)
	return parsed, err == nil
}

func sortedKeys[V any](object map[string]V) []string {
	return slices.Sorted(maps.Keys(object))
}

func unknownKeys(object map[string]any, supported ...string) []string {
	return slices.DeleteFunc(sortedKeys(object), func(key string) bool {
		return slices.Contains(supported, key)
	})
}
