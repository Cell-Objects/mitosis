package stepcodec

import (
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/wake"
)

var (
	unitType     = reflect.TypeFor[option.Unit]()
	heapIdType   = reflect.TypeFor[core.HeapId]()
	snapshotType = reflect.TypeFor[wake.AlarmSnapshot]()
	outcomeType  = reflect.TypeFor[core.AlarmFinishedOutcome]()
	stringerType = reflect.TypeFor[fmt.Stringer]()
)

var tupleTypes = map[reflect.Type]bool{
	reflect.TypeFor[core.CasGuardMatch]():         true,
	reflect.TypeFor[core.RemoteCacheOwnerLease](): true,
	reflect.TypeFor[core.EvictErrorRefused]():     true,
	reflect.TypeFor[core.EvictErrorCancelled]():   true,
	reflect.TypeFor[core.EvictErrorFailed]():      true,
}

var EffectNames = []string{
	"EvictionAdmission", "EvictionFinished", "ScheduleTimer", "ReadSelfNodeLease", "CasNodeLease",
	"ReadLocalCells", "ReadOwner", "ReadNodeLease", "RecoverNodeLog", "ReadCapacityPeers", "CasOwner",
	"ReconcileWakeEntry", "ReleaseOwner", "AdoptReleased", "CancelCellActivity", "Restore", "StartRuntime",
	"Publish", "EnsureDurable", "AwaitDurable", "VerifyOwnership", "StopRuntime", "AbandonEvictionStop",
	"FireAlarm", "AbortAlarm", "Complete", "Release", "CompleteWorker", "CloseWebSocket", "Halt",
}

func Event(event core.Event) string { return variant(event, "Event") }

func Effect(effect core.Effect) string { return variant(effect, "Effect") }

func Phase(phase core.Phase) string { return variant(phase, "Phase") }

func IsOption(t reflect.Type, name string) bool {
	return t.Kind() == reflect.Struct && t.PkgPath() == unitType.PkgPath() && strings.HasPrefix(t.Name(), name+"[")
}

func Snake(name string) string {
	var b strings.Builder
	for i, r := range name {
		if r >= 'A' && r <= 'Z' {
			if i > 0 && (name[i-1] < 'A' || name[i-1] > 'Z') {
				b.WriteByte('_')
			}
			r += 'a' - 'A'
		}
		b.WriteRune(r)
	}
	return b.String()
}

func Text(v any) string {
	var b strings.Builder
	Write(&b, v)
	return b.String()
}

func Write(b *strings.Builder, v any) { write(b, reflect.ValueOf(v)) }

func variant(v any, iface string) string {
	var b strings.Builder
	writeVariant(&b, v, iface)
	return b.String()
}

func writeVariant(b *strings.Builder, v any, iface string) {
	writeStruct(b, reflect.ValueOf(v), strings.TrimPrefix(reflect.TypeOf(v).Name(), iface))
}

func write(b *strings.Builder, v reflect.Value) {
	t := v.Type()
	switch {
	case t == unitType:
		b.WriteString("()")
		return
	case t == heapIdType:
		fmt.Fprintf(b, "HeapId(%d)", v.Uint())
		return
	case t == snapshotType:
		snapshot, ok := v.Interface().(wake.AlarmSnapshot)
		if !ok {
			panic("stepcodec: a snapshot that is none")
		}
		atMs, source := option.None[int64](), option.None[wake.AlarmSource]()
		if value, ok := snapshot.AtMs(); ok {
			atMs = option.Some(value)
		}
		if value, ok := snapshot.Source(); ok {
			source = option.Some(value)
		}
		b.WriteString("AlarmSnapshot { at_ms: ")
		Write(b, atMs)
		b.WriteString(", source: ")
		Write(b, source)
		b.WriteString(" }")
		return
	case t == outcomeType:
		b.WriteByte('(')
		for i := range v.NumField() {
			if i > 0 {
				b.WriteString(", ")
			}
			write(b, v.Field(i))
		}
		b.WriteByte(')')
		return
	case IsOption(t, "Opt"):
		if !v.FieldByName("Ok").Bool() {
			b.WriteString("None")
			return
		}
		b.WriteString("Some(")
		write(b, v.FieldByName("Value"))
		b.WriteByte(')')
		return
	case IsOption(t, "Result"):
		if v.FieldByName("ok").Bool() {
			b.WriteString("Ok(")
			write(b, v.FieldByName("Value"))
		} else {
			b.WriteString("Err(")
			write(b, v.FieldByName("Err"))
		}
		b.WriteByte(')')
		return
	}
	switch t.Kind() {
	case reflect.Interface:
		if v.IsNil() {
			b.WriteString("<nil " + t.Name() + ">")
			return
		}
		elem := v.Elem()
		writeStruct(b, elem, strings.TrimPrefix(elem.Type().Name(), t.Name()))
	case reflect.Struct:
		writeStruct(b, v, t.Name())
	case reflect.Slice:
		b.WriteByte('[')
		for i := range v.Len() {
			if i > 0 {
				b.WriteString(", ")
			}
			write(b, v.Index(i))
		}
		b.WriteByte(']')
	case reflect.Uint8:
		if t.Implements(stringerType) {
			fmt.Fprint(b, v.Interface())
			return
		}
		b.WriteString(strconv.FormatUint(v.Uint(), 10))
	case reflect.Uint, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		b.WriteString(strconv.FormatUint(v.Uint(), 10))
	case reflect.Int, reflect.Int32, reflect.Int64:
		b.WriteString(strconv.FormatInt(v.Int(), 10))
	case reflect.Bool:
		b.WriteString(strconv.FormatBool(v.Bool()))
	case reflect.String:
		b.WriteString(strconv.Quote(v.String()))
	default:
		panic("stepcodec: no Rust Debug form for " + t.String())
	}
}

var fieldNames sync.Map

func namesOf(t reflect.Type) []string {
	if names, ok := fieldNames.Load(t); ok {
		if names, ok := names.([]string); ok {
			return names
		}
	}
	names := make([]string, t.NumField())
	for i := range names {
		names[i] = Snake(t.Field(i).Name) + ": "
		if i > 0 {
			names[i] = ", " + names[i]
		}
	}
	fieldNames.Store(t, names)
	return names
}

func writeStruct(b *strings.Builder, v reflect.Value, name string) {
	t := v.Type()
	b.WriteString(name)
	if t.NumField() == 0 {
		return
	}
	if tupleTypes[t] {
		b.WriteByte('(')
		write(b, v.Field(0))
		b.WriteByte(')')
		return
	}
	b.WriteString(" { ")
	for i, before := range namesOf(t) {
		if omitted(t, v, i) {
			continue
		}
		b.WriteString(before)
		write(b, v.Field(i))
	}
	b.WriteString(" }")
}

func omitted(t reflect.Type, v reflect.Value, i int) bool {
	if t.Field(i).Tag.Get("stepcodec") != "omitzero" {
		return false
	}
	if i == 0 {
		panic("stepcodec: the first field of " + t.Name() + " may not be omitted")
	}
	return v.Field(i).IsZero()
}
