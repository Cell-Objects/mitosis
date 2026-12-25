package logline

import (
	"errors"
	"log/slog"
	"strings"
)

func Error(err error) slog.Attr {
	if err == nil {
		return slog.Any("error", nil)
	}
	return slog.Any("error", errorValue{err})
}

func ErrorText(text string) slog.Attr { return slog.Any("error", Display(text)) }

func ErrorString(text string) slog.Attr { return slog.String("error", text) }

type errorValue struct{ err error }

func (e errorValue) Error() string { return Chain(e.err) }
func (e errorValue) Unwrap() error { return e.err }

func Outermost(err error) string {
	for {
		cause := errors.Unwrap(err)
		if cause == nil {
			return err.Error()
		}
		text, rest := err.Error(), cause.Error()
		if text == rest {
			err = cause
			continue
		}
		return strings.TrimSuffix(text, ": "+rest)
	}
}

func Chain(err error) string {
	text := err.Error()
	cause := errors.Unwrap(err)
	if cause == nil {
		return text
	}
	rest := cause.Error()
	switch {
	case text == rest:
		return Chain(cause)
	case strings.HasSuffix(text, ": "+rest):
		return strings.TrimSuffix(text, rest) + Chain(cause)
	case strings.Contains(text, rest):
		return strings.Replace(text, rest, Chain(cause), 1)
	}
	return text + ": " + Chain(cause)
}
