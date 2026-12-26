package pool

import "math/bits"

// Spacing is the distance between consecutive frames, in a form that finds the
// frame an offset is in without a divide: this runs once or more per packet,
// and a 64-bit divide is up to twenty cycles that buy nothing.
//
// A power of two is a shift and a mask. Any other distance is a multiplication
// by its reciprocal, of which the high half is the quotient. That is exact for
// every offset below 2^38 and every distance up to 2^17. The reciprocal is 2^64
// divided by the distance and rounded up, so it is less than one too large.
// Times the offset and divided by 2^64 again, that adds less than 2^-26 to the
// quotient, which is never closer than 2^-17 to the next whole number. The
// largest region a backend reserves is 2^21 frames of 2^16 bytes and a little,
// well inside that.
type Spacing struct {
	size  uint64
	mask  uint64 // size-1, for a power of two
	inv   uint64 // the reciprocal, and zero for a power of two
	shift uint   // log2(size), for a power of two
}

// NewSpacing describes frames size bytes apart.
func NewSpacing(size int) Spacing {
	s := Spacing{size: uint64(size)}
	if size&(size-1) == 0 {
		s.mask = s.size - 1
		s.shift = uint(bits.TrailingZeros64(s.size))
		return s
	}
	s.inv = Reciprocal(size)
	return s
}

// Reciprocal is what an offset is multiplied by to find its frame, for the C
// that does the same. It is zero for a power of two, which needs none.
func Reciprocal(size int) uint64 {
	if size&(size-1) == 0 {
		return 0
	}
	return ^uint64(0)/uint64(size) + 1
}

// Size is the distance itself.
func (s *Spacing) Size() uint64 { return s.size }

// Index is which frame off is in, counted from the start of the region.
func (s *Spacing) Index(off uint64) uint64 {
	if s.inv == 0 {
		return off >> s.shift
	}
	i, _ := bits.Mul64(off, s.inv)
	return i
}

// Base is where the frame that contains off starts.
func (s *Spacing) Base(off uint64) uint64 {
	if s.inv == 0 {
		return off &^ s.mask
	}
	i, _ := bits.Mul64(off, s.inv)
	return i * s.size
}
