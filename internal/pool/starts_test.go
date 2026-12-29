package pool

import "testing"

// Whatever the distance of the frames, PushAll takes their starts and nothing else.
func TestPushAllTakesOnlyStarts(t *testing.T) {
	for _, size := range []int{1, 3, 64, 192, 2048, 2176, 2304, 2432, 4096, 9216 + 256, 1<<20 + 64} {
		for _, base := range []int{0, 5} {
			const frames, origin = 100, 1<<46 + 12345
			lo, hi := uint64(base*size), uint64((base+frames)*size)
			at := map[uint64]bool{}
			for f := uint64(0); f <= frames+1; f++ {
				for d := uint64(0); d < 70; d++ {
					at[lo+f*uint64(size)+d] = true
					at[lo+f*uint64(size)-d] = true
				}
				at[lo+f*uint64(size)+uint64(size)/2] = true
			}
			for bit := range 64 {
				at[lo+1<<bit] = true
				at[lo-1<<bit] = true
				at[lo+uint64(size)<<bit] = true
			}
			for a := range at {
				p := New(base, frames, size)
				p.Pop(1, nil)
				want := a >= lo && a < hi && (a-lo)%uint64(size) == 0
				if Checked() {
					want = false
				}
				if got := p.PushAll([]uint64{a + origin}, origin); got != want {
					t.Fatalf("frames %d bytes apart from %d on: %d is taken: %v", size, lo, a, got)
				} else if got && p.Pop(1, nil)[0] != a {
					t.Fatalf("frames %d bytes apart from %d on: %d comes back as another", size, lo, a)
				}
			}
		}
	}
}
