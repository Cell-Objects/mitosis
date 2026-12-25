package actor

import "sync/atomic"

type Reply[T any] struct {
	deliver func(T) bool
}

func ReplyTo[T any](deliver func(T) bool) Reply[T] { return Reply[T]{deliver: deliver} }

func (r Reply[T]) Send(value T) bool { return r.deliver != nil && r.deliver(value) }

type Waiter[T any] struct {
	answer  chan T
	settled atomic.Bool
}

func NewReply[T any]() (Reply[T], *Waiter[T]) {
	w := &Waiter[T]{answer: make(chan T, 1)}
	return ReplyTo(func(value T) bool {
		if !w.settled.CompareAndSwap(false, true) {
			return false
		}
		w.answer <- value
		return true
	}), w
}

func (w *Waiter[T]) Abandon() bool { return w.settled.CompareAndSwap(false, true) }
