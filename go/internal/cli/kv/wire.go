package kvcmd

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/kv"
)

type byteArray []byte

func (b byteArray) MarshalJSON() ([]byte, error) {
	out := make([]byte, 0, 4*len(b)+2)
	out = append(out, '[')
	for i, value := range b {
		if i > 0 {
			out = append(out, ',')
		}
		out = strconv.AppendUint(out, uint64(value), 10)
	}
	return append(out, ']'), nil
}

func putRequest(key string, value []byte, metadata, expiration, expirationTTL any) map[string]any {
	request := map[string]any{
		"op":            "put",
		"key":           key,
		"value":         byteArray(value),
		"tag":           "bytes",
		"metadata":      metadata,
		"expiration":    expiration,
		"expirationTtl": expirationTTL,
	}
	if len(value) > kv.MaxInlineValueBytes {
		request["op"] = "put-base64"
		request["value"] = base64.StdEncoding.EncodeToString(value)
	}
	return request
}

func replyValue(reply any, raw json.RawMessage) ([]byte, error) {
	if member(reply, "valueEncoding") == "base64" {
		text, ok := member(reply, "value").(string)
		value, valid := decodeBase64(text)
		if !ok || !valid {
			return nil, errors.New("the namespace reply carried invalid base64")
		}
		return value, nil
	}
	numbers, ok := member(reply, "value").([]any)
	if !ok {
		return nil, fmt.Errorf("the namespace reply carried no value: %s", raw)
	}
	value := make([]byte, 0, len(numbers))
	for _, element := range numbers {
		number, _ := element.(json.Number)
		if parsed, err := strconv.ParseUint(number.String(), 10, 64); err == nil {
			value = append(value, byte(parsed))
		}
	}
	return value, nil
}

func decodeBase64(text string) (value []byte, ok bool) {
	value, err := base64.RawStdEncoding.DecodeString(strings.ReplaceAll(text, "=", ""))
	return value, err == nil
}

func decode(text []byte) (any, error) {
	var value any
	return value, decodeInto(text, &value)
}

func decodeInto(text []byte, into any) error {
	if !utf8.Valid(text) {
		return errors.New("stream did not contain valid UTF-8")
	}
	decoder := json.NewDecoder(bytes.NewReader(text))
	decoder.UseNumber()
	if err := decoder.Decode(into); err != nil {
		return err
	}
	if _, err := decoder.Token(); !outcome.Ended(err) {
		return errors.New("trailing characters")
	}
	if hasLoneSurrogate(text) {
		return errors.New("lone surrogate in a string escape")
	}
	return nil
}

func hasLoneSurrogate(text []byte) bool {
	unit := func(at []byte) uint64 {
		if len(at) < 6 || at[0] != '\\' || at[1] != 'u' {
			return 0
		}
		value, _ := strconv.ParseUint(string(at[2:6]), 16, 16)
		return value
	}
	for {
		at := bytes.IndexByte(text, '\\')
		if at < 0 {
			return false
		}
		text = text[at:]
		switch first := unit(text); {
		case first < 0xd800 || first > 0xdfff:
			text = text[2:]
		case first > 0xdbff:
			return true
		default:
			if second := unit(text[6:]); second < 0xdc00 || second > 0xdfff {
				return true
			}
			text = text[12:]
		}
	}
}

func member(value any, name string) any {
	object, _ := value.(map[string]any)
	return object[name]
}

func readKey(reply any, raw json.RawMessage) outcome.Read[[]byte] {
	found, ok := member(reply, "found").(bool)
	if !ok {
		return outcome.Failed[[]byte]{Err: fmt.Errorf("the namespace reply did not say whether the key was found: %s", raw)}
	}
	if !found {
		return outcome.Absent[[]byte]{}
	}
	value, err := replyValue(reply, raw)
	return outcome.Classify(value, "", err, nil)
}

func keyName(entry any) (string, error) {
	name, ok := member(entry, "name").(string)
	if !ok {
		return "", errors.New("the namespace listed a key without a name")
	}
	return name, nil
}

func integer(value any) (int64, bool) {
	number, ok := value.(json.Number)
	if !ok {
		return 0, false
	}
	parsed, err := strconv.ParseInt(number.String(), 10, 64)
	return parsed, err == nil
}

func expirationSeconds(entry any) any {
	milliseconds, ok := integer(member(entry, "expiration"))
	if !ok {
		return nil
	}
	return milliseconds / 1000
}

func parsedMetadata(metadata any) any {
	text, ok := metadata.(string)
	if !ok {
		return metadata
	}
	value, err := decode([]byte(text))
	if err != nil {
		return text
	}
	return value
}
