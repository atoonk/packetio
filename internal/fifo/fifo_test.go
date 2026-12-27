package fifo

import (
	"math/rand"
	"slices"
	"testing"
)

// The queue does what a slice does that is cut at the front, for sizes that are
// not a power of two as well.
func TestQueueKeepsTheOrder(t *testing.T) {
	for _, size := range []int{0, 1, 2, 5, 8} {
		q, next := New[int](size), 0
		var want []int
		rnd := rand.New(rand.NewSource(1))
		for i := 0; i < 2000; i++ {
			if rnd.Intn(2) == 0 {
				ok := q.Push(next)
				if ok != (len(want) < size) {
					t.Fatalf("size %d: Push with %d in it said %v", size, len(want), ok)
				}
				if ok {
					want = append(want, next)
				}
				next++
			} else if len(want) > 0 {
				if v := q.Pop(); v != want[0] {
					t.Fatalf("size %d: Pop gave %d, want %d", size, v, want[0])
				}
				want = want[1:]
			}
			var all []int
			q.All(func(v int) bool { all = append(all, v); return true })
			if !slices.Equal(all, want) || q.Len() != len(want) || q.Cap() != size {
				t.Fatalf("size %d: has %v (%d of %d), want %v", size, all, q.Len(), q.Cap(), want)
			}
		}
	}
}

func TestPopOfNothing(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("Pop of an empty queue returned")
		}
	}()
	q := New[int](3)
	q.Pop()
}
