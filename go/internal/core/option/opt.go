package option

type Opt[T any] struct {
	Value T
	Ok    bool
}

func Some[T any](v T) Opt[T] {
	return Opt[T]{Value: v, Ok: true}
}

func None[T any]() Opt[T] {
	var zero T
	return Opt[T]{Value: zero, Ok: false}
}

func (o Opt[T]) IsSome() bool { return o.Ok }

func (o Opt[T]) IsNone() bool { return !o.Ok }

func (o Opt[T]) Get() (T, bool) {
	if !o.Ok {
		var zero T
		return zero, false
	}
	return o.Value, true
}

func (o Opt[T]) UnwrapOr(fallback T) T {
	if o.Ok {
		return o.Value
	}
	return fallback
}

type Result[T, E any] struct {
	Value T
	Err   E
	ok    bool
}

func Ok[E, T any](v T) Result[T, E] {
	var zero E
	return Result[T, E]{Value: v, Err: zero, ok: true}
}

func Err[T, E any](e E) Result[T, E] {
	var zero T
	return Result[T, E]{Value: zero, Err: e, ok: false}
}

func (r Result[T, E]) IsOk() bool { return r.ok }

func (r Result[T, E]) IsErr() bool { return !r.ok }

func (r Result[T, E]) Get() (T, bool) { return r.Value, r.ok }

type Unit struct{}
