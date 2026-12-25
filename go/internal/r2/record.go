package r2

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
)

const envelopeName = "cellobjects-r2"

const celldEnvelopeName = "celld-r2"

type HTTPMetadata struct {
	ContentType        *string `json:"contentType,omitempty"`
	ContentLanguage    *string `json:"contentLanguage,omitempty"`
	ContentDisposition *string `json:"contentDisposition,omitempty"`
	ContentEncoding    *string `json:"contentEncoding,omitempty"`
	CacheControl       *string `json:"cacheControl,omitempty"`
	CacheExpiry        *int64  `json:"cacheExpiry,omitempty"`
}

var contentHeaders = []struct {
	name   string
	header bucket.Headers
	field  func(*HTTPMetadata) **string
}{
	{"cacheControl", bucket.HeaderCacheControl, func(h *HTTPMetadata) **string { return &h.CacheControl }},
	{"contentDisposition", bucket.HeaderContentDisposition, func(h *HTTPMetadata) **string { return &h.ContentDisposition }},
	{"contentEncoding", bucket.HeaderContentEncoding, func(h *HTTPMetadata) **string { return &h.ContentEncoding }},
	{"contentLanguage", bucket.HeaderContentLanguage, func(h *HTTPMetadata) **string { return &h.ContentLanguage }},
	{"contentType", bucket.HeaderContentType, func(h *HTTPMetadata) **string { return &h.ContentType }},
}

type envelope struct {
	Custom       map[string]string `json:"custom,omitempty"`
	HTTP         HTTPMetadata      `json:"http"`
	Checksums    map[string]string `json:"checksums,omitempty"`
	StorageClass *string           `json:"storageClass,omitempty"`
}

func (e *envelope) attributes() (bucket.Attributes, error) {
	value, err := asciiJSON(e)
	if err != nil {
		return bucket.Attributes{}, fmt.Errorf("encode the R2 object record: %w", err)
	}
	a := bucket.Attributes{Metadata: []bucket.MetadataEntry{{Name: envelopeName, Value: value}}}
	for _, h := range contentHeaders {
		if value := *h.field(&e.HTTP); value != nil {
			a.SetHeader(h.header, *value)
		}
	}
	return a, nil
}

func readEnvelope(a *bucket.Attributes) envelope {
	var e envelope
	value, found := a.MetadataValue(envelopeName)
	if !found {
		value, found = a.MetadataValue(celldEnvelopeName)
	}
	if !found || !decodeEnvelope(value, &e) {
		e = envelope{Custom: make(map[string]string, len(a.Metadata))}
		for _, entry := range a.Metadata {
			e.Custom[entry.Name] = entry.Value
		}
	}
	for _, h := range contentHeaders {
		*h.field(&e.HTTP) = nil
		if value, present := a.Header(h.header); present {
			*h.field(&e.HTTP) = &value
		}
	}
	return e
}

func decodeEnvelope(text string, e *envelope) bool {
	fields, ok := object([]byte(text))
	if !ok {
		return false
	}
	for name, raw := range fields {
		switch name {
		case "custom":
			ok = decodeStrings(raw, &e.Custom)
		case "checksums":
			ok = decodeStrings(raw, &e.Checksums)
		case "storageClass":
			ok = json.Unmarshal(raw, &e.StorageClass) == nil
		case "http":
			ok = decodeHTTP(raw, &e.HTTP)
		}
		if !ok {
			return false
		}
	}
	return true
}

func decodeHTTP(raw json.RawMessage, h *HTTPMetadata) bool {
	fields, ok := object(raw)
	if !ok {
		return false
	}
	for name, raw := range fields {
		var err error
		switch name {
		case "cacheExpiry":
			err = json.Unmarshal(raw, &h.CacheExpiry)
		case "contentType", "contentLanguage", "contentDisposition", "contentEncoding", "cacheControl":
			err = json.Unmarshal(raw, new(string))
		}
		if err != nil {
			return false
		}
	}
	return true
}

func decodeStrings(raw json.RawMessage, into *map[string]string) bool {
	fields, ok := object(raw)
	if !ok {
		return false
	}
	out := make(map[string]string, len(fields))
	for name, raw := range fields {
		var value *string
		if json.Unmarshal(raw, &value) != nil || value == nil {
			return false
		}
		out[name] = *value
	}
	*into = out
	return true
}

func object(raw []byte) (map[string]json.RawMessage, bool) {
	var fields map[string]json.RawMessage
	err := json.Unmarshal(raw, &fields)
	return fields, err == nil && fields != nil
}

func asciiJSON(value any) (string, error) {
	text, err := encode(value)
	if err != nil {
		return "", err
	}
	out := make([]byte, 0, len(text))
	for len(text) > 0 {
		r, size := utf8.DecodeRune(text)
		text = text[size:]
		switch {
		case r < utf8.RuneSelf:
			out = append(out, byte(r))
		case r > 0xffff:
			high, low := utf16.EncodeRune(r)
			out = fmt.Appendf(out, `\u%04x\u%04x`, high, low)
		default:
			out = fmt.Appendf(out, `\u%04x`, r)
		}
	}
	return string(out), nil
}

func encode(value any) ([]byte, error) {
	var encoded bytes.Buffer
	encoder := json.NewEncoder(&encoded)
	encoder.SetEscapeHTML(false)
	err := encoder.Encode(value)
	return bytes.TrimSuffix(encoded.Bytes(), []byte("\n")), err
}

type Object struct {
	Key          string
	Size         uint64
	ETag         string
	Version      string
	UploadedMs   int64
	HTTP         HTTPMetadata
	Custom       map[string]string
	Checksums    map[string]string
	StorageClass string
	Range        *ObjectRange
}

type ObjectRange struct {
	Offset uint64 `json:"offset"`
	Length uint64 `json:"length"`
}

func NewObject(key string, meta *bucket.Meta, served *ObjectRange) Object {
	e := readEnvelope(&meta.Attributes)
	o := Object{
		Key: key, Size: meta.Size, ETag: meta.ETag, Version: meta.Version, UploadedMs: meta.ModifiedMs,
		HTTP: e.HTTP, Custom: e.Custom, Checksums: e.Checksums, StorageClass: "Standard", Range: served,
	}
	if o.Version == "" {
		o.Version = meta.ETag
	}
	if e.StorageClass != nil {
		o.StorageClass = *e.StorageClass
	}
	return o
}

func (o Object) MarshalJSON() ([]byte, error) {
	orEmpty := func(m map[string]string) map[string]string {
		if m == nil {
			return map[string]string{}
		}
		return m
	}
	return encode(struct {
		Checksums    map[string]string `json:"checksums"`
		Custom       map[string]string `json:"custom"`
		ETag         *string           `json:"etag"`
		HTTP         HTTPMetadata      `json:"http"`
		Key          string            `json:"key"`
		Range        *ObjectRange      `json:"range,omitempty"`
		Size         uint64            `json:"size"`
		StorageClass string            `json:"storageClass"`
		UploadedMs   int64             `json:"uploaded"`
		Version      *string           `json:"version"`
	}{
		orEmpty(o.Checksums), orEmpty(o.Custom), nilIfEmpty(o.ETag), o.HTTP, o.Key, o.Range, o.Size,
		o.StorageClass, o.UploadedMs, nilIfEmpty(o.Version),
	})
}

func nilIfEmpty(text string) *string {
	if text == "" {
		return nil
	}
	return &text
}

type Field struct{ Name, Value string }

func (h HTTPMetadata) Fields() []Field {
	var fields []Field
	for i, c := range contentHeaders {
		if value := *c.field(&h); value != nil {
			fields = append(fields, Field{c.name, *value})
		}
		if i == 0 && h.CacheExpiry != nil {
			fields = append(fields, Field{"cacheExpiry", strconv.FormatInt(*h.CacheExpiry, 10)})
		}
	}
	return fields
}
