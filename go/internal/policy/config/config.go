package config

import (
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/rustdebug"
)

type Kind int

const (
	KindUnknown Kind = iota
	KindFlag
	KindUint
	KindPositive
	KindMillis
	KindSeconds
	KindBytes
	KindMiB
	KindEnum
	KindText
	KindPath
	KindURL
	KindList
	KindPrefix
	KindMarker
)

type Origin int

const (
	Celld Origin = iota + 1
	GoOnly
	TestHook
	Removed
	Library
	Platform
)

func (o Origin) String() string {
	switch o {
	case Celld:
		return "celld"
	case GoOnly:
		return "go-only"
	case TestHook:
		return "test-hook"
	case Removed:
		return "removed"
	case Library:
		return "library"
	case Platform:
		return "platform"
	}
	return "origin(" + strconv.Itoa(int(o)) + ")"
}

type Check int

const (
	Unchecked Check = iota
	CheckFlag
	CheckPositive
	CheckNumber
	CheckNumberOrEmpty
)

type Spec struct {
	Name       string
	Kind       Kind
	Origin     Origin
	Engine     bool
	Secret     bool
	Process    bool
	Family     bool
	Check      Check
	At         int
	Instead    string
	EmptyInert bool
	Decision   string
	Note       string
}

var rows = func() map[string]Spec {
	rows := make(map[string]Spec, len(Settings))
	for _, s := range Settings {
		rows[s.Name] = s
	}
	return rows
}()

func (s Spec) FromProcess() bool {
	return s.Process || s.Origin == Library || s.Origin == Platform
}

func Lookup(name string) (Spec, bool) {
	s, ok := rows[name]
	return s, ok
}

type Source func(name string) (value string, set bool)

var ErrUnregistered = errors.New("not in the settings registry (go/internal/policy/config)")

type Problem int

const (
	NotUTF8 Problem = iota + 1
	NotNumber
	Zero
	OutOfRange
	NotFlag
	NotListed
)

type Error struct {
	Name, Value string
	Kind        Kind
	Problem     Problem
	Number      uint64
	Min, Max    uint64
	Want        string
	Err         error
}

func (e *Error) Error() string {
	switch e.Problem {
	case NotUTF8:
		return fmt.Sprintf("read %s: environment variable was not valid unicode: %q", e.Name, e.Value)
	case NotNumber:
		return fmt.Sprintf("%s has invalid value %s: %s", e.Name, rustdebug.String(e.Value), parseIntError(e.Value, e.Err))
	case Zero:
		return e.Name + " must be greater than zero, not 0"
	case OutOfRange:
		return fmt.Sprintf("%s must be between %d and %d, not %d", e.Name, e.Min, e.Max, e.Number)
	case NotFlag:
		return fmt.Sprintf("%s must be 0 or 1, not %s", e.Name, rustdebug.String(e.Value))
	case NotListed:
		return fmt.Sprintf("%s must be %s, not %s", e.Name, e.Want, rustdebug.String(e.Value))
	}
	return e.Name + " is refused"
}

func (e *Error) Unwrap() error { return e.Err }

func row(name string, kinds ...Kind) (Spec, error) {
	spec, ok := Lookup(name)
	if !ok {
		return Spec{}, fmt.Errorf("%s: %w", name, ErrUnregistered)
	}
	if len(kinds) > 0 && !slices.Contains(kinds, spec.Kind) {
		return Spec{}, fmt.Errorf("%s: registered as kind %d, read as another", name, spec.Kind)
	}
	return spec, nil
}

func Raw(src Source, name string) (value string, set bool) {
	if _, err := row(name); err != nil {
		panic(err)
	}
	return src(name)
}

func String(src Source, name string) string {
	value, _ := Raw(src, name)
	return value
}

func CacheDir(src Source) string {
	if cache := String(src, "XDG_CACHE_HOME"); filepath.IsAbs(cache) {
		return cache
	}
	if home := String(src, "HOME"); filepath.IsAbs(home) {
		return filepath.Join(home, ".cache")
	}
	return ""
}

func Text(src Source, name string) outcome.Read[string] {
	return lookup(src, name)
}

func lookup(src Source, name string, kinds ...Kind) outcome.Read[string] {

	spec, err := row(name, kinds...)
	if err != nil {
		return outcome.Failed[string]{Err: err}
	}
	value, set := src(name)
	if !utf8.ValidString(value) {
		return outcome.Failed[string]{Err: &Error{Name: name, Value: value, Kind: spec.Kind, Problem: NotUTF8}}
	}
	return outcome.FromLookup[string](value, set, nil)
}

func Flag(src Source, name string, fallback bool) (bool, error) {
	value, set, err := outcome.Get(lookup(src, name, KindFlag))
	switch {
	case err != nil:
		return false, err
	case !set:
		return fallback, nil
	case value == "0":
		return false, nil
	case value == "1":
		return true, nil
	}
	return false, &Error{Name: name, Value: value, Kind: KindFlag, Problem: NotFlag}
}

var numbers = []Kind{KindUint, KindPositive, KindMillis, KindSeconds, KindBytes, KindMiB}

func Uint(src Source, name string, fallback, min, max uint64) (uint64, error) {
	return number(src, name, fallback, min, max, true)
}

func Digits(src Source, name string, fallback, min, max uint64) (uint64, error) {
	return number(src, name, fallback, min, max, false)
}

func number(src Source, name string, fallback, min, max uint64, plus bool) (uint64, error) {
	value, found, err := outcome.Get(readNumber(src, name, min, max, plus))
	if err != nil || !found {
		return fallback, err
	}
	return value, nil
}

func ReadUint(src Source, name string, min, max uint64) outcome.Read[uint64] {
	return readNumber(src, name, min, max, true)
}

func readNumber(src Source, name string, min, max uint64, plus bool) outcome.Read[uint64] {
	text, set, err := outcome.Get(lookup(src, name, numbers...))
	var bad *Error
	if errors.As(err, &bad) {
		bad.Min, bad.Max = min, max
		_, bad.Err = strconv.ParseUint(bad.Value, 10, 64)
	}
	if err != nil || !set {
		return outcome.FromLookup(uint64(0), false, err)
	}
	digits := text
	if plus {
		digits = strings.TrimPrefix(text, "+")
	}
	value, err := strconv.ParseUint(digits, 10, 64)
	refused := &Error{Name: name, Value: text, Kind: rows[name].Kind, Number: value, Min: min, Max: max, Err: err}
	switch {
	case err != nil:
		refused.Problem = NotNumber
	case value == 0 && min == 1:
		refused.Problem = Zero
	case value < min || value > max:
		refused.Problem = OutOfRange
	default:
		return outcome.Found[uint64]{Value: value}
	}
	return outcome.Failed[uint64]{Err: refused}
}

func Int(src Source, name string, fallback int64) (int64, error) {
	text, set, err := outcome.Get(lookup(src, name, numbers...))
	if err != nil || !set {
		return fallback, err
	}
	value, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return fallback, &Error{Name: name, Value: text, Kind: rows[name].Kind, Problem: NotNumber, Err: err}
	}
	return value, nil
}

func Enum(src Source, name, fallback string, values ...string) (string, error) {
	value, set, err := outcome.Get(lookup(src, name, KindEnum))
	if err != nil || !set {
		return fallback, err
	}
	if !slices.Contains(values, value) {
		return fallback, &Error{Name: name, Value: value, Kind: KindEnum, Problem: NotListed, Want: strings.Join(values, " or ")}
	}
	return value, nil
}

func parseIntError(text string, err error) string {
	digits := text
	if len(text) > 1 {
		digits = strings.TrimPrefix(text, "+")
	}
	switch {
	case text == "":
		return "cannot parse integer from empty string"
	case errors.Is(err, strconv.ErrRange) && strings.Trim(digits, "0123456789") == "":
		return "number too large to fit in target type"
	}
	return "invalid digit found in string"
}
