// Package pool holds the free-frame list shared by packetio backends.
package pool

import "sync/atomic"

// Frames is a LIFO free list of frame offsets for one direction of one queue.
//
// It is not synchronized, by design. Each pool belongs to exactly one
// goroutine, and pools that a receive goroutine and a transmit goroutine touch
// concurrently must cover disjoint ranges of the region. That is what lets the
// packet path run without a lock. go-afxdp learned this the hard way: sharing
// one free list across both directions handed the same frame to a fill and a
// transmit at once, which corrupts packets on the wire and is invisible in
// local counters.
//
// A LIFO rather than a FIFO because the most recently freed frame is the one
// most likely to still be in cache.
type Frames struct {
	free      []uint64
	startMask uint64  // the bits no frame start has set
	spacing   Spacing // for index and the checked build
	base      uint64
	end       uint64
	first     uint64 // the index of the frame at base
	// rejected is atomic only so that a monitoring goroutine may read it
	// through Stats while the queue's goroutine writes it. It is written on the
	// refusal path alone, which a healthy queue never takes, so this costs
	// nothing on the packet path.
	rejected atomic.Uint64

	// in records which frames are on the free list, one bit each. It is only
	// allocated in a checked build; see check_on.go for why it is not always
	// on.
	in []uint64
}

// New builds a pool holding count frames, frameSize bytes apart, starting at
// frame index base. The frames cover
// [base*frameSize, (base+count)*frameSize) of the region.
func New(base, count, frameSize int) *Frames {
	p := &Frames{
		free: make([]uint64, count),
		// The lowest set bit of the distance divides every multiple of it.
		startMask: uint64(frameSize&-frameSize) - 1,
		spacing:   NewSpacing(frameSize),
		base:      uint64(base) * uint64(frameSize),
		first:     uint64(base),
	}
	p.end = p.base + uint64(count)*uint64(frameSize)
	p.initChecks(count)
	// Fill so that the first frames popped are the lowest addresses: nicer to
	// read in a packet capture and in a hex dump of the region.
	for i := 0; i < count; i++ {
		p.free[i] = uint64(base+count-1-i) * uint64(frameSize)
	}
	return p
}

// Len is how many frames are free.
func (p *Frames) Len() int { return len(p.free) }

// FrameSize is the distance from one frame to the next.
func (p *Frames) FrameSize() int { return int(p.spacing.size) }

// Owns reports whether addr falls inside a frame of this pool. It is for
// assertions and tests, not for the packet path.
func (p *Frames) Owns(addr uint64) bool { return addr >= p.base && addr < p.end }

// Pop removes up to n frames and appends their offsets to dst, returning the
// grown slice. It appends fewer than n when fewer are free, and allocates
// nothing when dst has the capacity.
func (p *Frames) Pop(n int, dst []uint64) []uint64 {
	if n > len(p.free) {
		n = len(p.free)
	}
	if n <= 0 {
		return dst
	}
	start := len(p.free) - n
	p.markTaken(p.free[start:])
	dst = append(dst, p.free[start:]...)
	p.free = p.free[:start]
	return dst
}

// index is which frame of this pool addr is, counted from the pool's base.
//
// Never a divide: this is called once per frame on the way in and once on the
// way out, which is once per packet on a forwarding path. Written as a divide
// first, it cost 13% of the transmit path, more than the check it exists to
// serve. See Spacing.
func (p *Frames) index(addr uint64) uint64 {
	return p.spacing.Index(addr) - p.first
}

// Push returns one frame. addr must be the start of a frame of this pool:
// callers hold a descriptor whose Addr may point past the frame start, so they
// round down first, with Base where frames are a power of two apart and with a
// Spacing of their own where they are not.
//
// A push is refused and counted, rather than appended, when the frame is not
// this pool's, when its address cannot be the start of one, or when the pool is
// already full. Every one of them is a caller returning a frame twice or to the
// wrong queue, and every one would otherwise hand a frame to two owners -- the
// corruption that is invisible in every other counter. It is a handful of
// instructions; not worth leaving out.
//
// Two things only the checked build refuses; see check_on.go. One is a frame
// that is already on the free list. The other is an address that is not the
// start of a frame, where frames are not a power of two apart: this build then
// only looks for a multiple of the lowest set bit of the distance, which for a
// distance of 4160 is 64. Callers push what the rounding gave them.
func (p *Frames) Push(addr uint64) {
	// markFree comes last, because in the checked build it records the frame as
	// free. There it refuses one that is already on the list: appending that
	// would put it there twice, and the next two Allocs would hand it to two
	// owners.
	if addr < p.base || addr >= p.end || addr&p.startMask != 0 ||
		len(p.free) >= cap(p.free) || !p.markFree(addr) {
		p.rejected.Add(1)
		return
	}
	p.free = append(p.free, addr)
}

// Rejected is how many pushes were refused: foreign, unaligned, surplus, or, in
// the checked build, already free. Anything but zero is a bug in the code above
// the pool.
func (p *Frames) Rejected() uint64 { return p.rejected.Load() }

// Base rounds a descriptor address down to the start of its frame. Frames are
// laid out at fixed multiples of the frame size from the start of the region, so
// this recovers the frame a descriptor belongs to whatever headroom it used.
//
// Only for frames a power of two apart, because it is a mask: at any other
// distance it returns a wrong address. A backend with such frames keeps a
// Spacing and calls its Base.
func (p *Frames) Base(addr uint64) uint64 { return addr &^ p.startMask }
