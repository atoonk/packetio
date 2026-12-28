package pool

import (
	"slices"
	"testing"
)

func TestTakeIsPop(t *testing.T) {
	a, b := New(4, 8, 2048), New(4, 8, 2048)
	for _, n := range []int{0, 3, 1, 4, 0} {
		if got, want := a.Take(n), b.Pop(n, nil); !slices.Equal(got, want) || a.Len() != b.Len() {
			t.Fatalf("%d frames: %v, %d left; want %v, %d left", n, got, a.Len(), want, b.Len())
		}
	}
	c := New(4, 8, 2048)
	for _, n := range []int{9, -1, 1 << 40, -1 << 63} {
		if got := c.Take(n); got != nil || c.Len() != 8 {
			t.Errorf("%d frames of 8: got %v, and %d are left", n, got, c.Len())
		}
	}
}
