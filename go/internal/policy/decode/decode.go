package decode

import (
	"bytes"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strconv"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type Mode int

const (
	Closed Mode = iota + 1
	Open
)

func (m Mode) String() string {
	switch m {
	case Closed:
		return "closed"
	case Open:
		return "open"
	}
	return "mode(" + strconv.Itoa(int(m)) + ")"
}

var ErrInvalid = errors.New("invalid encoding")

type Kind int

const (
	KindSyntax Kind = iota + 1
	KindUnknownField
	KindDuplicate
	KindMissing
	KindNull
	KindTrailing
	KindType
	KindValue
)

func (k Kind) String() string {
	switch k {
	case KindSyntax:
		return "syntax"
	case KindUnknownField:
		return "unknown field"
	case KindDuplicate:
		return "duplicate field"
	case KindMissing:
		return "missing field"
	case KindNull:
		return "null"
	case KindTrailing:
		return "trailing data"
	case KindType:
		return "wrong type"
	case KindValue:
		return "invalid value"
	}
	return "kind(" + strconv.Itoa(int(k)) + ")"
}

type Error struct {
	Kind  Kind
	Field string
	Err   error
}

func (e *Error) Error() string {
	text := e.Kind.String()
	if e.Field != "" {
		text += " " + strconv.Quote(e.Field)
	}
	if e.Err != nil {
		text += ": " + e.Err.Error()
	}
	return text
}

func (e *Error) Unwrap() error { return e.Err }

func (e *Error) Is(target error) bool { return target == ErrInvalid }

func JSON[T any](data []byte, mode Mode) (T, error) {
	var value T
	if err := Into(data, &value, mode); err != nil {
		var zero T
		return zero, err
	}
	return value, nil
}

func Into(data []byte, into any, mode Mode) error {
	if mode != Closed && mode != Open {
		return &Error{Kind: KindValue, Err: fmt.Errorf("no decode mode (%v)", mode)}
	}
	target := reflect.ValueOf(into)
	if target.Kind() != reflect.Pointer || target.IsNil() {
		return &Error{Kind: KindValue, Err: fmt.Errorf("decode into %T: not a non-nil pointer", into)}
	}
	outer := json.NewDecoder(bytes.NewReader(data))
	var raw json.RawMessage
	if err := outer.Decode(&raw); err != nil {
		return classify(err)
	}
	if _, err := outer.Token(); !outcome.Ended(err) {
		return &Error{Kind: KindTrailing, Err: errors.New("text after the JSON value")}
	}
	if err := walk(target.Type().Elem(), raw, "", mode); err != nil {
		return err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if mode == Closed {
		decoder.DisallowUnknownFields()
	}
	if err := decoder.Decode(into); err != nil {
		return classify(err)
	}
	return nil
}

func classify(err error) error {
	var own *Error
	if errors.As(err, &own) {
		return own
	}
	var syntax *json.SyntaxError
	var typ *json.UnmarshalTypeError
	switch {
	case errors.As(err, &syntax), outcome.Ended(err), errors.Is(err, io.ErrUnexpectedEOF):
		return &Error{Kind: KindSyntax, Err: err}
	case errors.As(err, &typ):
		return &Error{Kind: KindType, Field: typ.Field, Err: err}
	}
	if name, ok := strings.CutPrefix(err.Error(), "json: unknown field "); ok {
		if unquoted, uerr := strconv.Unquote(name); uerr == nil {
			name = unquoted
		}
		return &Error{Kind: KindUnknownField, Field: name, Err: err}
	}
	return &Error{Kind: KindValue, Err: err}
}

var (
	jsonUnmarshaler = reflect.TypeFor[json.Unmarshaler]()
	textUnmarshaler = reflect.TypeFor[encoding.TextUnmarshaler]()
)

func custom(t reflect.Type) bool {
	return t.Implements(jsonUnmarshaler) || reflect.PointerTo(t).Implements(jsonUnmarshaler) ||
		t.Implements(textUnmarshaler) || reflect.PointerTo(t).Implements(textUnmarshaler)
}

func isNull(raw []byte) bool { return string(raw) == "null" }

func nullable(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Slice, reflect.Map:
		return true
	default:
		return false
	}
}

func walk(t reflect.Type, raw []byte, path string, mode Mode) error {
	if isNull(raw) {
		if nullable(t) {
			return nil
		}
		return &Error{Kind: KindNull, Field: path}
	}
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if custom(t) {
		return nil
	}
	switch t.Kind() {
	case reflect.Struct:
		return walkStruct(t, raw, path, mode)
	case reflect.Slice, reflect.Array:
		if t.Elem().Kind() == reflect.Uint8 {
			return nil
		}
		return eachItem(raw, func(i int, item []byte) error {
			return walk(t.Elem(), item, fmt.Sprintf("%s[%d]", path, i), mode)
		})
	case reflect.Map:
		entry := func(key string) string { return fmt.Sprintf("%s[%s]", path, key) }
		return eachMember(raw, entry, func(key string, value []byte) error {
			return walk(t.Elem(), value, entry(key), mode)
		})
	default:
		return nil
	}
}

func walkStruct(t reflect.Type, raw []byte, path string, mode Mode) error {
	if raw[0] != '{' {
		return nil
	}
	fields := structFields(t)
	byName := make(map[string]field, len(fields))
	for _, f := range fields {
		byName[f.name] = f
	}
	present := map[string]bool{}
	member := func(key string) string { return join(path, key) }
	err := eachMember(raw, member, func(key string, value []byte) error {
		f, ok := byName[key]
		if !ok {
			for _, other := range fields {
				if strings.EqualFold(other.name, key) {
					return &Error{Kind: KindUnknownField, Field: join(path, key),
						Err: fmt.Errorf("not the field %q: names are matched exactly", other.name)}
				}
			}
			if mode == Closed {
				return &Error{Kind: KindUnknownField, Field: join(path, key)}
			}
			return nil
		}
		present[key] = true
		if isNull(value) {
			if f.null {
				return nil
			}
			return &Error{Kind: KindNull, Field: join(path, key)}
		}
		return walk(f.typ, value, join(path, key), mode)
	})
	if err != nil {
		return err
	}
	for _, f := range fields {
		if !f.absent && !present[f.name] {
			return &Error{Kind: KindMissing, Field: join(path, f.name)}
		}
	}
	return nil
}

func eachMember(raw []byte, name func(key string) string, fn func(key string, value []byte) error) error {
	if len(raw) == 0 || raw[0] != '{' {
		return nil
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if _, err := decoder.Token(); err != nil {
		return &Error{Kind: KindSyntax, Err: err}
	}
	seen := map[string]bool{}
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return &Error{Kind: KindSyntax, Err: err}
		}
		key, _ := token.(string)
		if seen[key] {
			return &Error{Kind: KindDuplicate, Field: name(key)}
		}
		seen[key] = true
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return &Error{Kind: KindSyntax, Field: name(key), Err: err}
		}
		if err := fn(key, value); err != nil {
			return err
		}
	}
	return nil
}

func eachItem(raw []byte, fn func(i int, item []byte) error) error {
	if len(raw) == 0 || raw[0] != '[' {
		return nil
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if _, err := decoder.Token(); err != nil {
		return &Error{Kind: KindSyntax, Err: err}
	}
	for i := 0; decoder.More(); i++ {
		var item json.RawMessage
		if err := decoder.Decode(&item); err != nil {
			return &Error{Kind: KindSyntax, Err: err}
		}
		if err := fn(i, item); err != nil {
			return err
		}
	}
	return nil
}

func join(path, name string) string {
	if path == "" {
		return name
	}
	return path + "." + name
}

type field struct {
	name         string
	typ          reflect.Type
	absent, null bool
}

func structFields(t reflect.Type) []field {
	var out []field
	for i := range t.NumField() {
		f := t.Field(i)
		tag := f.Tag.Get("json")
		if tag == "-" {
			continue
		}
		name, options, _ := strings.Cut(tag, ",")
		if f.Anonymous && name == "" {
			embedded := f.Type
			if embedded.Kind() == reflect.Pointer {
				embedded = embedded.Elem()
			}
			if embedded.Kind() == reflect.Struct && !custom(embedded) {
				promoted := structFields(embedded)
				if f.Type.Kind() == reflect.Pointer {
					for j := range promoted {
						promoted[j].absent = true
					}
				}
				out = append(out, promoted...)
				continue
			}
		}
		if !f.IsExported() {
			continue
		}
		if name == "" {
			name = f.Name
		}
		optional := f.Type.Kind() == reflect.Pointer
		for option := range strings.SplitSeq(options, ",") {
			if option == "omitempty" || option == "omitzero" {
				optional = true
			}
		}
		read := field{name: name, typ: f.Type, absent: optional, null: optional || nullable(f.Type)}
		switch f.Tag.Get("decode") {
		case "optional":
			read.absent, read.null = true, true
		case "default":
			read.absent, read.null = true, false
		case "required":
			read.absent, read.null = false, false
		}
		out = append(out, read)
	}
	return out
}
