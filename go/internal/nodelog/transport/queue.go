package transport

import "sync"

type queue[T any] struct {
	ready chan struct{}

	mu     sync.Mutex
	items  []T
	closed bool
}

type popState uint8

const (
	empty popState = iota
	popped
	finished
)

func newQueue[T any]() queue[T] {
	return queue[T]{ready: make(chan struct{}, 1)}
}

func (q *queue[T]) wake() {
	select {
	case q.ready <- struct{}{}:
	default:
	}
}

func (q *queue[T]) push(item T) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return false
	}
	q.items = append(q.items, item)
	q.wake()
	return true
}

func (q *queue[T]) close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.closed = true
	q.wake()
}

func (q *queue[T]) pop() (T, popState) {
	q.mu.Lock()
	defer q.mu.Unlock()
	var item T
	if len(q.items) == 0 {
		if q.closed {
			return item, finished
		}
		return item, empty
	}
	item, q.items[0] = q.items[0], item
	q.items = q.items[1:]
	return item, popped
}

func (q *queue[T]) drain() []T {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.closed = true
	items := q.items
	q.items = nil
	return items
}
