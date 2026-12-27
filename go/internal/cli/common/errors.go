package common

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"net"
	"net/url"
	"os"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/rustdebug"
)

type UsageError struct{ Message string }

func (e *UsageError) Error() string { return e.Message }

func Usagef(format string, args ...any) error {
	return &UsageError{Message: fmt.Sprintf(format, args...)}
}

func Chain(err error) []string {
	var messages []string
	for {
		text := err.Error()
		switch err.(type) {
		case *url.Error, *net.OpError, *fs.PathError, *os.SyscallError, *bucket.Error:
			return append(messages, text)
		}
		cause := errors.Unwrap(err)
		if cause == nil {
			return append(messages, text)
		}
		if text != cause.Error() {
			context, ok := strings.CutSuffix(text, ": "+cause.Error())
			if !ok {
				return append(messages, text)
			}
			messages = append(messages, context)
		}
		err = cause
	}
}

func Outermost(err error) string { return Chain(err)[0] }

func PrintError(out io.Writer, err error) {
	chain := Chain(err)
	var text strings.Builder
	text.WriteString("Error: " + string(Indented(chain[0], "")))
	if causes := chain[1:]; len(causes) > 0 {
		text.WriteString("\n\nCaused by:")
		for i, cause := range causes {
			first, rest := "    ", "    "
			if len(causes) > 1 {
				first, rest = fmt.Sprintf("%5d: ", i), "       "
			}
			text.WriteString("\n" + first + string(Indented(cause, rest)))
		}
	}
	text.WriteByte('\n')
	_, _ = io.WriteString(out, text.String())
}

func UTF8Error(data []byte) error {
	cont := func(i int) (byte, bool, bool) {
		if i >= len(data) {
			return 0, false, false
		}
		return data[i], true, data[i]&0xc0 == 0x80
	}
	for i := 0; i < len(data); {
		first := data[i]
		if first < 0x80 {
			i++
			continue
		}
		invalid := func(n int) error {
			return fmt.Errorf("invalid utf-8 sequence of %d bytes from index %d", n, i)
		}
		incomplete := fmt.Errorf("incomplete utf-8 byte sequence from index %d", i)
		var width int
		switch {
		case first >= 0xc2 && first <= 0xdf:
			width = 2
		case first >= 0xe0 && first <= 0xef:
			width = 3
		case first >= 0xf0 && first <= 0xf4:
			width = 4
		default:
			return invalid(1)
		}
		second, ok, _ := cont(i + 1)
		if !ok {
			return incomplete
		}
		lo, hi := byte(0x80), byte(0xbf)
		switch first {
		case 0xe0:
			lo = 0xa0
		case 0xed:
			hi = 0x9f
		case 0xf0:
			lo = 0x90
		case 0xf4:
			hi = 0x8f
		}
		if second < lo || second > hi {
			return invalid(1)
		}
		for k := 2; k < width; k++ {
			_, ok, isCont := cont(i + k)
			if !ok {
				return incomplete
			}
			if !isCont {
				return invalid(k)
			}
		}
		i += width
	}
	return nil
}

func DebugString(text string) string { return rustdebug.String(text) }

func parseUint(text string, limit uint64) (value uint64, problem string) {
	digits := text
	if len(text) > 1 {
		digits = strings.TrimPrefix(text, "+")
	}
	if text == "" {
		return 0, "cannot parse integer from empty string"
	}
	overflow := false
	for i := 0; i < len(digits); i++ {
		digit := uint64(digits[i]) - '0'
		if digits[i] < '0' || digits[i] > '9' {
			return 0, "invalid digit found in string"
		}
		if value > (math.MaxUint64-digit)/10 {
			overflow = true
		}
		value = value*10 + digit
	}
	if overflow || value > limit {
		return 0, "number too large to fit in target type"
	}
	return value, ""
}
