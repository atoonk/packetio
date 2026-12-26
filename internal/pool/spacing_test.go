package pool

import (
	"math/bits"
	"math/rand"
	"testing"
)

// strides is every distance a backend may use, and some it does not.
func strides() []int {
	var s []int
	for size := 64; size <= 1<<16; size *= 2 {
		s = append(s, size)
		if size >= 512 {
			s = append(s, size-64, size+64, size+128)
		}
	}
	return s
}

// Index and Base must agree with a division for the first and last byte of
// every frame of the largest region there is: 2^21 frames, whatever their size.
func TestSpacingIsADivision(t *testing.T) {
	const maxFrames = 1 << 21
	step := 1
	if testing.Short() {
		step = 97
	}
	for _, stride := range strides() {
		s := NewSpacing(stride)
		if s.Size() != uint64(stride) {
			t.Fatalf("Size() = %d, want %d", s.Size(), stride)
		}
		check := func(off uint64) {
			i := off / uint64(stride)
			if s.Index(off) != i || s.Base(off) != i*uint64(stride) {
				t.Fatalf("%d apart, offset %d: Index %d and Base %d, want %d and %d",
					stride, off, s.Index(off), s.Base(off), i, i*uint64(stride))
			}
		}
		for f := 0; f < maxFrames; f += step {
			start := uint64(f) * uint64(stride)
			check(start)
			check(start + uint64(stride) - 1)
		}
		check(maxFrames*uint64(stride) - 1)
		check(maxFrames * uint64(stride))
		check(1<<38 - 1)
		rnd := rand.New(rand.NewSource(int64(stride)))
		for i := 0; i < 100000; i++ {
			check(uint64(rnd.Int63n(1 << 38)))
		}
	}
}

// The comment on Spacing claims a bound rather than a test result, so check the
// bound: how far above the true quotient the reciprocal can land.
func TestReciprocalErrorIsBelowTheGap(t *testing.T) {
	for _, stride := range strides() {
		s := NewSpacing(stride)
		if s.inv == 0 {
			continue
		}
		// inv*stride is 2^64 and an excess below stride.
		hi, excess := bits.Mul64(s.inv, s.size)
		if hi != 1 || excess >= s.size {
			t.Fatalf("%d apart: inverse*stride is %d*2^64+%d", stride, hi, excess)
		}
	}
}

// A pool of frames an odd number of cache lines apart does everything the other
// kind does: every frame out and back, and nothing else accepted.
func TestFramesFurtherApart(t *testing.T) {
	const stride, first, count = 4096 + 64, 3, 130
	p := New(first, count, stride)
	if p.FrameSize() != stride {
		t.Fatalf("FrameSize() = %d", p.FrameSize())
	}
	got := p.Pop(count, nil)
	for i, addr := range got {
		if addr != uint64(first+i)*stride && addr != uint64(first+count-1-i)*stride {
			t.Fatalf("frame %d is at %d", i, addr)
		}
		if b := p.spacing.Base(addr + stride - 1); b != addr {
			t.Fatalf("Base of the last byte of %d is %d", addr, b)
		}
	}
	wrong := []uint64{got[0] + 8, (first - 1) * stride, (first + count) * stride}
	if Checked() {
		wrong = append(wrong, got[0]+64, got[0]+4096)
	}
	for _, addr := range wrong {
		before := p.Rejected()
		p.Push(addr)
		if p.Rejected() != before+1 {
			t.Errorf("%d was accepted, and is no frame of this pool", addr)
		}
	}
	for _, addr := range got {
		p.Push(p.spacing.Base(addr + 320))
	}
	if p.Len() != count {
		t.Errorf("%d frames came back, want %d", p.Len(), count)
	}
}

// What a backend does with each frame. One with frames a power of two apart uses
// Base; one with any other distance rounds with its own Spacing.
func BenchmarkPopPush(b *testing.B) {
	dst := make([]uint64, 0, 32)
	b.Run("Base", func(b *testing.B) {
		p := New(0, 4096, 4096)
		for i := 0; i < b.N; i += 32 {
			dst = p.Pop(32, dst[:0])
			for _, a := range dst {
				p.Push(p.Base(a + 320))
			}
		}
	})
	b.Run("Spacing", func(b *testing.B) {
		p, s := New(0, 4096, 4160), NewSpacing(4160)
		for i := 0; i < b.N; i += 32 {
			dst = p.Pop(32, dst[:0])
			for _, a := range dst {
				p.Push(s.Base(a + 320))
			}
		}
	})
}
