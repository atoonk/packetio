// Package fifo is a queue of fixed size, for one goroutine.
package fifo

// Queue gives values back in the order they were put in, so that none waits for
// ever while others come and go. The zero Queue has room for nothing.
type Queue[T any] struct {
	buf  []T
	head int // the oldest value
	n    int
}

// New makes a queue with room for size values.
func New[T any](size int) Queue[T] { return Queue[T]{buf: make([]T, size)} }

// Len is how many values are in the queue.
func (q *Queue[T]) Len() int { return q.n }

// Cap is how many values it has room for.
func (q *Queue[T]) Cap() int { return len(q.buf) }

// Push adds a value, and reports whether there was room for it.
func (q *Queue[T]) Push(v T) bool {
	if q.n == len(q.buf) {
		return false
	}
	i := q.head + q.n
	if i >= len(q.buf) {
		i -= len(q.buf)
	}
	q.buf[i] = v
	q.n++
	return true
}

// Pop takes out the oldest value. There must be one.
func (q *Queue[T]) Pop() T {
	if q.n == 0 {
		panic("fifo: Pop of an empty queue")
	}
	v := q.buf[q.head]
	if q.head++; q.head == len(q.buf) {
		q.head = 0
	}
	q.n--
	return v
}

// All calls yield for every value, oldest first, and leaves them where they are.
func (q *Queue[T]) All(yield func(T) bool) {
	for i := 0; i < q.n; i++ {
		if !yield(q.buf[(q.head+i)%len(q.buf)]) {
			return
		}
	}
}
