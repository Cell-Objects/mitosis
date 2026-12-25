package outcome

import (
	"errors"
	"io"
	"io/fs"
)

var ErrNoOutcome = errors.New("no outcome")

type Read[T any] interface {
	isRead(T)
}

type Found[T any] struct {
	Value T
	Token string
}

type Absent[T any] struct{}

type Failed[T any] struct {
	Err error
}

func (Found[T]) isRead(T)  {}
func (Absent[T]) isRead(T) {}
func (Failed[T]) isRead(T) {}

func Classify[T any](value T, token string, err error, absent func(error) bool) Read[T] {
	switch {
	case err == nil:
		return Found[T]{Value: value, Token: token}
	case absent != nil && absent(err):
		return Absent[T]{}
	}
	return Failed[T]{Err: err}
}

func File[T any](value T, err error) Read[T] {
	return Classify(value, "", err, gone)
}

func Removed(err error) error {
	if gone(err) {
		return nil
	}
	return err
}

func gone(err error) bool { return errors.Is(err, fs.ErrNotExist) }

func Get[T any](r Read[T]) (value T, found bool, err error) {
	switch r := r.(type) {
	case Found[T]:
		return r.Value, true, nil
	case Absent[T]:
		return value, false, nil
	case Failed[T]:
		return value, false, failure(r.Err)
	}
	return value, false, ErrNoOutcome
}

func Name[T any](r Read[T]) string {
	switch r.(type) {
	case Found[T]:
		return "found"
	case Absent[T]:
		return "absent"
	case Failed[T]:
		return "failed"
	}
	return "failed"
}

func failure(err error) error {
	if err == nil {
		return ErrNoOutcome
	}
	return err
}

func Ended(err error) bool {
	return err == io.EOF
}
