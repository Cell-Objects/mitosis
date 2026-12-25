package parts

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
)

const (
	RequiredTag = "required"
	OptionalTag = "optional"
)

type Part struct {
	Set       string
	Name      string
	Required  bool
	Why       string
	Connected bool
}

func (p Part) ID() string { return p.Set + "." + p.Name }

func Of(set any) []Part {
	v := reflect.Indirect(reflect.ValueOf(set))
	if v.Kind() != reflect.Struct {
		panic(fmt.Sprintf("parts: %T is not a set of parts", set))
	}
	t, name := v.Type(), nameOf(v.Type())
	var all []Part
	for i := range t.NumField() {
		field := t.Field(i)
		why, required := field.Tag.Lookup(RequiredTag)
		if !required {
			var optional bool
			if why, optional = field.Tag.Lookup(OptionalTag); !optional {
				continue
			}
		}
		all = append(all, Part{Set: name, Name: field.Name, Required: required, Why: why, Connected: connected(v.Field(i))})
	}
	return all
}

func nameOf(t reflect.Type) string {
	path := t.PkgPath()
	if _, under, found := strings.Cut(path, "/internal/"); found {
		path = under
	} else {
		path = path[strings.LastIndexByte(path, '/')+1:]
	}
	name, _, _ := strings.Cut(t.Name(), "[")
	return path + "." + name
}

func connected(v reflect.Value) bool {
	switch v.Kind() {
	case reflect.Interface:
		return !v.IsNil() && connected(v.Elem())
	case reflect.Pointer, reflect.Func, reflect.Chan, reflect.Map, reflect.Slice:
		return !v.IsNil()
	case reflect.Struct, reflect.Array:
		return true
	default:
		return !v.IsZero()
	}
}

type MissingError struct{ Parts []Part }

func (e *MissingError) Error() string {
	var text strings.Builder
	for i, part := range e.Parts {
		if i == 0 {
			fmt.Fprintf(&text, "%s can't be made without ", part.Set)
		} else {
			text.WriteString("; ")
		}
		text.WriteString(part.Name + ": " + part.Why)
	}
	return text.String()
}

func Check(set any) error {
	missing := slices.DeleteFunc(Of(set), func(p Part) bool { return !p.Required || p.Connected })
	if len(missing) == 0 {
		return nil
	}
	return &MissingError{missing}
}

func Must(set any) {
	if err := Check(set); err != nil {
		panic(err)
	}
}

func Refuse(err *error) {
	switch r := recover().(type) {
	case nil:
	case *MissingError:
		*err = r
	default:
		panic(r)
	}
}

var ErrCannot = errors.New("cannot")

func Cannot(what, why string) error { return cannot{what, why} }

type cannot struct{ what, why string }

func (c cannot) Error() string        { return "cannot " + c.what + ": " + c.why }
func (c cannot) Is(target error) bool { return target == ErrCannot }

type List struct {
	mu   sync.Mutex
	sets []string
	of   map[string][]Part
}

func (l *List) Add(set any) {
	all := Of(set)
	name := nameOf(reflect.Indirect(reflect.ValueOf(set)).Type())
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.of == nil {
		l.of = map[string][]Part{}
	}
	if _, known := l.of[name]; !known {
		l.sets = append(l.sets, name)
	}
	l.of[name] = all
}

func (l *List) All() []Part {
	l.mu.Lock()
	defer l.mu.Unlock()
	var all []Part
	for _, name := range l.sets {
		all = append(all, l.of[name]...)
	}
	return all
}

func (l *List) Connected() int { return len(l.All()) - len(l.Absent()) }

func (l *List) Absent() []Part {
	return slices.DeleteFunc(l.All(), func(p Part) bool { return p.Connected })
}
