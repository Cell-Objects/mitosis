package trace

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const (
	maxText       = 1 << 10
	maxHead       = 256
	maxBinaryHead = 32
	maxItems      = 32
	maxDepth      = 12
)

type encoder struct{ b []byte }

func Render(v any) string {
	e := &encoder{}
	e.value(v, 0, true, false)
	return string(e.b)
}

func (e *encoder) value(v any, depth int, typed, vars bool) {
	if depth > maxDepth {
		e.string("…")
		return
	}
	switch x := v.(type) {
	case nil:
		e.b = append(e.b, "null"...)
		return
	case Secret:
		e.redacted(false, 0)
		return
	case string:
		e.text(x)
		return
	case []byte:
		e.bytes(x)
		return
	case json.RawMessage:
		e.bytes(x)
		return
	case time.Duration:
		e.ms(x)
		return
	case time.Time:
		e.string(x.UTC().Format(time.RFC3339Nano))
		return
	case *url.URL:
		if x == nil {
			e.b = append(e.b, "null"...)
		} else {
			e.text(x.Redacted())
		}
		return
	case url.URL:
		e.text(x.Redacted())
		return
	case proto.Message:
		if x == nil {
			e.b = append(e.b, "null"...)
			return
		}
		m := x.ProtoReflect()
		if !m.IsValid() {
			e.b = append(e.b, "null"...)
			return
		}
		e.message(m, depth, typed, vars)
		return
	case error:
		rv := reflect.ValueOf(x)
		if (rv.Kind() == reflect.Pointer || rv.Kind() == reflect.Interface) && rv.IsNil() {
			e.b = append(e.b, "null"...)
			return
		}
		e.text(x.Error())
		return
	case fmt.Stringer:
		rv := reflect.ValueOf(x)
		if rv.Kind() == reflect.Pointer && rv.IsNil() {
			e.b = append(e.b, "null"...)
			return
		}
		if k := reflect.Indirect(rv).Kind(); k != reflect.Struct && k != reflect.Slice && k != reflect.Map && k != reflect.Array {
			e.text(x.String())
			return
		}
		if k := reflect.Indirect(rv).Kind(); k == reflect.Struct && !hasExported(reflect.Indirect(rv).Type()) {
			e.text(x.String())
			return
		}
	}
	e.reflect(reflect.ValueOf(v), depth, typed, vars)
}

func hasExported(t reflect.Type) bool {
	for i := 0; i < t.NumField(); i++ {
		if t.Field(i).IsExported() {
			return true
		}
	}
	return false
}

func (e *encoder) reflect(v reflect.Value, depth int, typed, vars bool) {
	if depth > maxDepth {
		e.string("…")
		return
	}
	switch v.Kind() {
	case reflect.Invalid:
		e.b = append(e.b, "null"...)
	case reflect.Pointer, reflect.Interface:
		if v.IsNil() {
			e.b = append(e.b, "null"...)
			return
		}
		if v.Kind() == reflect.Interface {
			typed = true
		}
		e.inner(v.Elem(), depth, typed, vars)
	case reflect.Bool:
		e.b = strconv.AppendBool(e.b, v.Bool())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		e.b = strconv.AppendInt(e.b, v.Int(), 10)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		e.b = strconv.AppendUint(e.b, v.Uint(), 10)
	case reflect.Float32, reflect.Float64:
		e.float(v.Float())
	case reflect.Complex64, reflect.Complex128:
		e.string(fmt.Sprint(v.Complex()))
	case reflect.String:
		e.text(v.String())
	case reflect.Slice, reflect.Array:
		if v.Kind() == reflect.Slice && v.IsNil() {
			e.b = append(e.b, "null"...)
			return
		}
		if v.Type().Elem().Kind() == reflect.Uint8 {
			if v.Kind() == reflect.Slice {
				e.bytes(v.Bytes())
			} else {
				b := make([]byte, v.Len())
				reflect.Copy(reflect.ValueOf(b), v)
				e.bytes(b)
			}
			return
		}
		e.b = append(e.b, '[')
		n := v.Len()
		for i := 0; i < n && i < maxItems; i++ {
			if i > 0 {
				e.b = append(e.b, ',')
			}
			e.inner(v.Index(i), depth+1, false, vars)
		}
		if n > maxItems {
			e.b = append(e.b, ',')
			e.string("…(+" + strconv.Itoa(n-maxItems) + " more)")
		}
		e.b = append(e.b, ']')
	case reflect.Map:
		if v.IsNil() {
			e.b = append(e.b, "null"...)
			return
		}
		keys := v.MapKeys()
		names := make([]string, len(keys))
		for i, k := range keys {
			names[i] = fmt.Sprint(k.Interface())
		}
		order := make([]int, len(keys))
		for i := range order {
			order[i] = i
		}
		slices.SortFunc(order, func(a, b int) int { return strings.Compare(names[a], names[b]) })
		e.b = append(e.b, '{')
		for i, at := range order {
			if i == maxItems {
				e.b = append(e.b, ',')
				e.string("…")
				e.b = append(e.b, ':')
				e.string("+" + strconv.Itoa(len(order)-maxItems) + " more")
				break
			}
			if i > 0 {
				e.b = append(e.b, ',')
			}
			e.string(names[at])
			e.b = append(e.b, ':')
			value := v.MapIndex(keys[at])
			if vars || secretName(names[at]) {
				e.redactedValue(value)
				continue
			}
			e.inner(value, depth+1, false, normal(names[at]) == "vars")
		}
		e.b = append(e.b, '}')
	case reflect.Struct:
		e.structure(v, depth, typed, vars)
	default:
		e.string(v.Type().String())
	}
}

func (e *encoder) inner(v reflect.Value, depth int, typed, vars bool) {
	if v.IsValid() && v.CanInterface() {
		e.value(v.Interface(), depth, typed, vars)
		return
	}
	e.reflect(v, depth, typed, vars)
}

func (e *encoder) structure(v reflect.Value, depth int, typed, vars bool) {
	t := v.Type()
	name := t.Name()
	if strings.HasPrefix(name, "Opt[") && t.NumField() == 2 && t.Field(0).Name == "Value" && t.Field(1).Name == "Ok" {
		if v.Field(1).Bool() {
			e.inner(v.Field(0), depth, typed, vars)
		} else {
			e.b = append(e.b, "null"...)
		}
		return
	}
	if strings.HasPrefix(name, "Result[") {
		if ok := v.FieldByName("ok"); ok.IsValid() && ok.Kind() == reflect.Bool {
			e.b = append(e.b, '{')
			if ok.Bool() {
				e.b = append(e.b, `"ok":`...)
				e.inner(v.FieldByName("Value"), depth+1, false, vars)
			} else {
				e.b = append(e.b, `"err":`...)
				e.inner(v.FieldByName("Err"), depth+1, false, vars)
			}
			e.b = append(e.b, '}')
			return
		}
	}
	if !hasExported(t) && v.CanInterface() {
		e.text(fmt.Sprintf("%+v", v.Interface()))
		return
	}
	e.b = append(e.b, '{')
	first := true
	comma := func() {
		if !first {
			e.b = append(e.b, ',')
		}
		first = false
	}
	if typed && name != "" {
		comma()
		e.b = append(e.b, `"type":`...)
		e.string(name)
	}
	pairSecret := pairNamesSecret(v)
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}
		key := f.Name
		if tag, _, _ := strings.Cut(f.Tag.Get("json"), ","); tag == "-" {
			continue
		} else if tag != "" {
			key = tag
		}
		fv := v.Field(i)
		comma()
		e.string(key)
		e.b = append(e.b, ':')
		switch {
		case f.Tag.Get("trace") == "secret", secretName(f.Name), secretName(key):
			e.redactedValue(fv)
		case vars && !isNameField(f.Name):
			e.redactedValue(fv)
		case pairSecret && isValueField(f.Name):
			e.redactedValue(fv)
		default:
			e.inner(fv, depth+1, false, normal(f.Name) == "vars" || normal(key) == "vars")
		}
	}
	e.b = append(e.b, '}')
}

func pairNamesSecret(v reflect.Value) bool {
	t := v.Type()
	var name reflect.Value
	hasValue := false
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		switch {
		case isNameField(f.Name) && f.Type.Kind() == reflect.String:
			name = v.Field(i)
		case isValueField(f.Name):
			hasValue = true
		}
	}
	return hasValue && name.IsValid() && secretName(name.String())
}

func isNameField(name string) bool {
	switch normal(name) {
	case "name", "key", "header":
		return true
	}
	return false
}

func isValueField(name string) bool {
	switch normal(name) {
	case "value", "values", "text":
		return true
	}
	return false
}

func (e *encoder) redactedValue(v reflect.Value) {
	for v.IsValid() && (v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface) && !v.IsNil() {
		v = v.Elem()
	}
	switch {
	case v.IsValid() && v.Kind() == reflect.String:
		e.redacted(true, v.Len())
	case v.IsValid() && v.Kind() == reflect.Slice && v.Type().Elem().Kind() == reflect.Uint8:
		e.redacted(true, v.Len())
	default:
		e.redacted(false, 0)
	}
}

func (e *encoder) redacted(withLength bool, n int) {
	if withLength && n > 0 {
		e.string("[redacted " + strconv.Itoa(n) + " bytes]")
		return
	}
	e.string("[redacted]")
}

func (e *encoder) message(m protoreflect.Message, depth int, typed, vars bool) {
	d := m.Descriptor()
	e.b = append(e.b, '{')
	first := true
	comma := func() {
		if !first {
			e.b = append(e.b, ',')
		}
		first = false
	}
	if typed && depth == 0 {
		comma()
		e.b = append(e.b, `"type":`...)
		e.string(string(d.Name()))
	}
	shown := secretMessages[string(d.Name())]
	pairSecret := false
	if name := d.Fields().ByName("name"); name != nil && name.Kind() == protoreflect.StringKind && d.Fields().ByName("value") != nil {
		pairSecret = secretName(m.Get(name).String())
	}
	fields := d.Fields()
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		if !m.Has(fd) {
			continue
		}
		name := string(fd.Name())
		comma()
		e.string(name)
		e.b = append(e.b, ':')
		value := m.Get(fd)
		switch {
		case shown != nil && !shown[name], secretName(name),
			pairSecret && isValueField(name), vars && !isNameField(name):
			e.redactedProto(fd, value)
		default:
			e.protoField(fd, value, depth+1, name == "vars")
		}
	}
	e.b = append(e.b, '}')
}

func (e *encoder) redactedProto(fd protoreflect.FieldDescriptor, v protoreflect.Value) {
	if !fd.IsList() && !fd.IsMap() {
		switch fd.Kind() {
		case protoreflect.StringKind:
			e.redacted(true, len(v.String()))
			return
		case protoreflect.BytesKind:
			e.redacted(true, len(v.Bytes()))
			return
		}
	}
	e.redacted(false, 0)
}

func (e *encoder) protoField(fd protoreflect.FieldDescriptor, v protoreflect.Value, depth int, vars bool) {
	switch {
	case fd.IsList():
		list := v.List()
		e.b = append(e.b, '[')
		for i := 0; i < list.Len() && i < maxItems; i++ {
			if i > 0 {
				e.b = append(e.b, ',')
			}
			e.protoScalar(fd, list.Get(i), depth, vars)
		}
		if list.Len() > maxItems {
			e.b = append(e.b, ',')
			e.string("…(+" + strconv.Itoa(list.Len()-maxItems) + " more)")
		}
		e.b = append(e.b, ']')
	case fd.IsMap():
		type entry struct {
			key string
			v   protoreflect.Value
		}
		var entries []entry
		v.Map().Range(func(k protoreflect.MapKey, v protoreflect.Value) bool {
			entries = append(entries, entry{k.String(), v})
			return true
		})
		slices.SortFunc(entries, func(a, b entry) int { return strings.Compare(a.key, b.key) })
		e.b = append(e.b, '{')
		for i, en := range entries {
			if i == maxItems {
				e.b = append(e.b, `,"…":`...)
				e.string("+" + strconv.Itoa(len(entries)-maxItems) + " more")
				break
			}
			if i > 0 {
				e.b = append(e.b, ',')
			}
			e.string(en.key)
			e.b = append(e.b, ':')
			if vars || secretName(en.key) {
				e.redactedProto(fd.MapValue(), en.v)
				continue
			}
			e.protoScalar(fd.MapValue(), en.v, depth, false)
		}
		e.b = append(e.b, '}')
	default:
		e.protoScalar(fd, v, depth, vars)
	}
}

func (e *encoder) protoScalar(fd protoreflect.FieldDescriptor, v protoreflect.Value, depth int, vars bool) {
	if depth > maxDepth {
		e.string("…")
		return
	}
	switch fd.Kind() {
	case protoreflect.MessageKind, protoreflect.GroupKind:
		e.message(v.Message(), depth, false, vars)
	case protoreflect.BytesKind:
		e.bytes(v.Bytes())
	case protoreflect.StringKind:
		e.text(v.String())
	case protoreflect.EnumKind:
		if ev := fd.Enum().Values().ByNumber(v.Enum()); ev != nil {
			e.string(string(ev.Name()))
		} else {
			e.b = strconv.AppendInt(e.b, int64(v.Enum()), 10)
		}
	case protoreflect.BoolKind:
		e.b = strconv.AppendBool(e.b, v.Bool())
	case protoreflect.FloatKind, protoreflect.DoubleKind:
		e.float(v.Float())
	case protoreflect.Uint32Kind, protoreflect.Uint64Kind, protoreflect.Fixed32Kind, protoreflect.Fixed64Kind:
		e.b = strconv.AppendUint(e.b, v.Uint(), 10)
	default:
		e.b = strconv.AppendInt(e.b, v.Int(), 10)
	}
}

func (e *encoder) bytes(b []byte) {
	e.b = append(e.b, `{"len":`...)
	e.b = strconv.AppendInt(e.b, int64(len(b)), 10)
	if len(b) == 0 {
		e.b = append(e.b, '}')
		return
	}
	head := b[:min(len(b), maxHead)]
	e.b = append(e.b, `,"head":`...)
	if valid := utf8.Valid(trimCutRune(head)); valid {
		e.string(redactText(string(head)))
	} else {
		head = head[:min(len(head), maxBinaryHead)]
		quoted := strconv.Quote(string(head))
		e.string(redactText(quoted[1 : len(quoted)-1]))
	}
	if len(head) == len(b) {
		e.b = append(e.b, '}')
		return
	}
	sum := sha256.Sum256(b)
	e.b = append(e.b, `,"sha256":"`...)
	e.b = hex.AppendEncode(e.b, sum[:8])
	e.b = append(e.b, `"}`...)
}

func trimCutRune(b []byte) []byte {
	for i := 0; i < 3 && len(b) > 0; i++ {
		r, size := utf8.DecodeLastRune(b)
		if r != utf8.RuneError || size != 1 {
			return b
		}
		if !utf8.RuneStart(b[len(b)-1]) || b[len(b)-1] >= 0xC0 {
			b = b[:len(b)-1]
			continue
		}
		return b
	}
	return b
}

func (e *encoder) text(s string) {
	if len(s) > maxText {
		cut := maxText
		for cut > 0 && !utf8.RuneStart(s[cut]) {
			cut--
		}
		e.string(redactText(s[:cut]) + "…(+" + strconv.Itoa(len(s)-cut) + " bytes)")
		return
	}
	e.string(redactText(s))
}

func (e *encoder) ms(d time.Duration) {
	e.b = strconv.AppendFloat(e.b, math.Round(float64(d)/1e3)/1e3, 'f', -1, 64)
}

func (e *encoder) float(f float64) {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		e.string(strconv.FormatFloat(f, 'g', -1, 64))
		return
	}
	e.b = strconv.AppendFloat(e.b, f, 'g', -1, 64)
}

func (e *encoder) string(s string) {
	const hexDigits = "0123456789abcdef"
	e.b = append(e.b, '"')
	start := 0
	for i := 0; i < len(s); {
		c := s[i]
		if c < utf8.RuneSelf {
			if c >= 0x20 && c != '"' && c != '\\' && c != 0x7f {
				i++
				continue
			}
			e.b = append(e.b, s[start:i]...)
			switch c {
			case '"', '\\':
				e.b = append(e.b, '\\', c)
			case '\n':
				e.b = append(e.b, '\\', 'n')
			case '\r':
				e.b = append(e.b, '\\', 'r')
			case '\t':
				e.b = append(e.b, '\\', 't')
			default:
				e.b = append(e.b, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0xf])
			}
			i++
			start = i
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			e.b = append(e.b, s[start:i]...)
			e.b = append(e.b, `�`...)
			i++
			start = i
			continue
		}
		if r == ' ' || r == ' ' {
			e.b = append(e.b, s[start:i]...)
			e.b = append(e.b, `\u202`...)
			e.b = append(e.b, hexDigits[r&0xf])
			i += size
			start = i
			continue
		}
		i += size
	}
	e.b = append(e.b, s[start:]...)
	e.b = append(e.b, '"')
}
