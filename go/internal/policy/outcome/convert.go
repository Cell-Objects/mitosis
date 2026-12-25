package outcome

import "github.com/Cell-Objects/mitosis-go/go/internal/core/option"

func FromLookup[T any](value T, found bool, err error) Read[T] {
	return FromVersion(value, "", found, err)
}

func FromVersion[T any](value T, token string, found bool, err error) Read[T] {
	if err != nil {
		return Failed[T]{Err: err}
	}
	if !found {
		return Absent[T]{}
	}
	return Found[T]{Value: value, Token: token}
}

func GetVersion[T any](r Read[T]) (value T, token string, found bool, err error) {
	switch v := r.(type) {
	case Found[T]:
		return v.Value, v.Token, true, nil
	case Absent[T]:
		return value, "", false, nil
	case Failed[T]:
		return value, "", false, failure(v.Err)
	}
	return value, "", false, ErrNoOutcome
}

func Map[A, B any](r Read[A], convert func(A) B) Read[B] {
	switch v := r.(type) {
	case Found[A]:
		return Found[B]{Value: convert(v.Value), Token: v.Token}
	case Absent[A]:
		return Absent[B]{}
	case Failed[A]:
		return Failed[B]{Err: failure(v.Err)}
	}
	return Failed[B]{Err: ErrNoOutcome}
}

func FromOptional[T any](v option.Opt[T], err error) Read[T] {
	value, found := v.Get()
	return FromLookup(value, found, err)
}

func Optional[T any](r Read[T]) (option.Opt[T], error) {
	v, found, err := Get(r)
	if !found {
		return option.None[T](), err
	}
	return option.Some(v), nil
}

func FromPointer[T any](v *T, err error) Read[*T] { return FromLookup(v, v != nil, err) }

func Pointer[T any](r Read[*T]) (*T, error) {
	v, _, err := Get(r)
	return v, err
}

func Accepted(w Write) (bool, error) {
	switch w.(type) {
	case Applied:
		return true, nil
	case Rejected:
		return false, nil
	case NotApplied, Ambiguous:
		return false, WriteErr(w)
	}
	return false, ErrNoOutcome
}
