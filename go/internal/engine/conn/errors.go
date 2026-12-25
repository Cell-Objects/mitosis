package conn

import (
	"errors"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
)

var (
	ErrClosed    = errors.New("engine connection closed")
	ErrPeerGone  = errors.New("engine connection: peer gone")
	ErrTooLarge  = errors.New("engine message exceeds its size limit")
	ErrNoRequest = errors.New("no unanswered request with this op")
	ErrNoStream  = errors.New("no unclaimed stream with this handle for this cell")
)

type ProtocolError struct{ Reason string }

func (e *ProtocolError) Error() string { return "engine protocol error: " + e.Reason }

func violation(format string, args ...any) error {
	return &ProtocolError{Reason: fmt.Sprintf(format, args...)}
}

type StreamError struct {
	Code       wire.StreamCode
	Message    string
	Remote     bool
	BeforeBody bool
}

func (e *StreamError) Error() string {
	text := "stream " + strings.ToLower(strings.TrimPrefix(e.Code.String(), "STREAM_CODE_"))
	if e.Message != "" {
		text += ": " + e.Message
	}
	return text
}

type PeerError struct {
	Kind    wire.ErrorKind
	Message string
}

func (e *PeerError) Error() string {
	return strings.ToLower(strings.TrimPrefix(e.Kind.String(), "ERROR_KIND_")) + ": " + cleanText(e.Message)
}

func (e *PeerError) Words() string {
	words := e.Message
	if len(words) <= maxWords {
		return words
	}
	end := maxWords
	for end > 0 && !utf8.RuneStart(words[end]) {
		end--
	}
	return words[:end]
}

const maxWords = 32 << 10

func ErrorOf(e *wire.Error) error {
	if e == nil {
		return nil
	}
	return &PeerError{Kind: e.GetKind(), Message: e.GetMessage()}
}

type AbandonedError struct {
	Op    uint64
	Cause error
}

func (e *AbandonedError) Error() string { return fmt.Sprintf("op %d abandoned: %v", e.Op, e.Cause) }
func (e *AbandonedError) Unwrap() error { return e.Cause }

func cleanText(s string) string {
	var b strings.Builder
	for i, r := range s {
		if b.Len() >= maxText {
			b.WriteString("...")
			break
		}
		switch {
		case r == utf8.RuneError && !strings.HasPrefix(s[i:], "�"):
			fmt.Fprintf(&b, `\x%02x`, s[i])
		case unicode.IsPrint(r):
			b.WriteRune(r)
		default:
			fmt.Fprintf(&b, `\u%04x`, r)
		}
	}
	return b.String()
}
