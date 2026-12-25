package fleetjson

import (
	"bytes"
	"encoding/json"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func Marshal(value any) ([]byte, error) { return marshal(value, "") }

func MarshalIndent(value any) ([]byte, error) { return marshal(value, "  ") }

func marshal(value any, indent string) ([]byte, error) {
	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", indent)
	if err := encoder.Encode(value); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(out.Bytes(), []byte("\n")), nil
}

func Ptr[T any](value option.Opt[T]) *T {
	if !value.Ok {
		return nil
	}
	return &value.Value
}

func Opt[T any](value *T) option.Opt[T] {
	if value == nil {
		return option.None[T]()
	}
	return option.Some(*value)
}

func List[T any](values []T) []T {
	if values == nil {
		return []T{}
	}
	return values
}
