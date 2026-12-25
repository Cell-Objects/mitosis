package assets

import (
	"math"
	"net/http"
	"strconv"
	"strings"
)

func visible(header http.Header, name string) (string, bool) {
	values := header[name]
	if len(values) == 0 {
		return "", false
	}
	for i := 0; i < len(values[0]); i++ {
		if c := values[0][i]; c < 0x20 && c != '\t' || c >= 0x7f {
			return "", false
		}
	}
	return values[0], true
}

func etagMatches(value, etag string) bool {
	for candidate := range strings.SplitSeq(value, ",") {
		candidate = strings.TrimSpace(candidate)
		if candidate == "*" || candidate == etag || candidate == "W/"+etag {
			return true
		}
	}
	return false
}

type rangeKind uint8

const (
	rangeFull rangeKind = iota
	rangePartial
	rangeUnsatisfiable
)

type byteRange struct {
	kind       rangeKind
	start, end uint64
}

func requestedRange(header http.Header, size uint64, etag string) byteRange {
	full := byteRange{kind: rangeFull}
	value, ok := visible(header, "Range")
	if !ok {
		return full
	}
	if condition, ok := visible(header, "If-Range"); ok && strings.TrimSpace(condition) != etag {
		return full
	}
	unit, spec, _ := strings.Cut(value, "=")
	first, last, found := strings.Cut(strings.TrimSpace(spec), "-")
	if !strings.EqualFold(strings.TrimSpace(unit), "bytes") || !found {
		return full
	}
	start, okFirst := position(first)
	end, okLast := position(last)
	if !okFirst && first != "" || !okLast && last != "" || first == "" && last == "" || first != "" && last != "" && end < start {
		return full
	}
	refused := byteRange{kind: rangeUnsatisfiable}
	switch {
	case size == 0, first != "" && start >= size, first == "" && end == 0:
		return refused
	case first == "":
		return byteRange{kind: rangePartial, start: size - min(end, size), end: size - 1}
	case last == "":
		end = size - 1
	}
	return byteRange{kind: rangePartial, start: start, end: min(end, size-1)}
}

func position(text string) (uint64, bool) {
	if text == "" || strings.Trim(text, "0123456789") != "" {
		return 0, false
	}
	value, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return math.MaxUint64, true
	}
	return value, true
}
