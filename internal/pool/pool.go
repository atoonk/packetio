// Package pool holds the free-frame list shared by packetio backends.
package pool

import (
	"sync/atomic"

	"github.com/atoonk/packetio"
)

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
	exact     exact   // for PushAll
	base      uint64
	end       uint64
	first     uint64 // the index of the frame at base
	// rejected is atomic only so that a monitoring goroutine may read it
	// through Stats while the queue's goroutine writes it. It is written on the
	// refusal path alone, which a healthy queue never takes, so this costs
	// nothing on the packet path.
	rejected atomic.Uint64

	// lent has a bit for every frame whose descriptor the caller has or sent,
	// and lentN is how many bits are set. It is nil until PopOwn is first
	// called: before that, every frame that is out was handed to the caller.
	lent  []uint64
	lentN int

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
		exact:     newExact(frameSize, count),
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

// Owns reports whether addr falls inside a frame of this pool.
func (p *Frames) Owns(addr uint64) bool { return addr >= p.base && addr < p.end }

// Pop removes up to n frames and appends their offsets to dst, returning the
// grown slice. It appends fewer than n when fewer are free, and allocates
// nothing when dst has the capacity.
func (p *Frames) Pop(n int, dst []uint64) []uint64 {
	before := len(p.free)
	dst = p.pop(n, dst)
	if p.lent != nil {
		p.lend(dst[len(dst)-(before-len(p.free)):])
	}
	return dst
}

// PopOwn is Pop for frames the queue fills and sends by itself, as SendFunc
// does. The caller never gets a descriptor for one, so when it has been sent it
// must not come out of Reclaim either; Lent is how the queue tells.
//
// A queue pays for telling them apart only if it hands out frames in both ways:
// one that never calls this has no bits to keep, and one that calls nothing else
// has none set.
func (p *Frames) PopOwn(n int, dst []uint64) []uint64 {
	if p.lent == nil {
		p.startLending()
	}
	return p.pop(n, dst)
}

func (p *Frames) pop(n int, dst []uint64) []uint64 {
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

// Lent reports whether this frame, which has to be one of this pool and not
// free, was handed out by Pop rather than by PopOwn.
func (p *Frames) Lent(addr uint64) bool {
	if p.lent == nil {
		return true
	}
	i := p.index(addr)
	return p.lent[i>>6]&(1<<(i&63)) != 0
}

// TellsApart reports whether PopOwn was ever called. If not, Lent is true for
// every frame that is out.
func (p *Frames) TellsApart() bool { return p.lent != nil }

// startLending begins to keep the lent bits. Every frame that is out now came
// from Pop.
func (p *Frames) startLending() {
	count := cap(p.free)
	p.lent = make([]uint64, (count+63)/64)
	for i := 0; i < count; i++ {
		p.lent[i>>6] |= 1 << (i & 63)
	}
	p.lentN = count
	for _, addr := range p.free {
		p.takeBack(addr)
	}
}

func (p *Frames) lend(addrs []uint64) {
	for _, addr := range addrs {
		i := p.index(addr)
		p.lent[i>>6] |= 1 << (i & 63)
	}
	p.lentN += len(addrs)
}

// takeBack clears a frame's lent bit, if it is set.
func (p *Frames) takeBack(addr uint64) {
	i := p.index(addr)
	if bit := uint64(1) << (i & 63); p.lent[i>>6]&bit != 0 {
		p.lent[i>>6] &^= bit
		p.lentN--
	}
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
//
// For a batch, PushAll, PushDescs and Recycle do the same at a fraction of the
// cost.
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
	if p.lentN != 0 {
		p.takeBack(addr)
	}
	p.free = append(p.free, addr)
}

// exact tells whether an offset is that of the start of a frame, with one multiplication.
//
// The distance of the frames is an odd number times a power of two, and in 64 bits an odd
// number has an inverse. Times that, the start of frame k is k times the power of two. A
// multiplication by an odd number can be undone, so nothing else becomes one of those.
type exact struct {
	inv  uint64
	low  uint64 // the bits below the power of two
	size uint64 // the frames times the power of two
}

func newExact(size, frames int) exact {
	power := uint64(size & -size)
	odd := uint64(size) / power
	inv := odd // right in three bits, and in twice as many after each step
	for range 5 {
		inv *= 2 - odd*inv
	}
	return exact{inv, power - 1, uint64(frames) * power}
}

// PushAll is Push for a whole batch, where nothing has to be looked at frame by
// frame but the address: each is origin and exactly the start of a frame, at any
// distance. It returns false, and has done nothing, unless all of them are frames
// of this pool that may simply go back. The caller then takes them one at a time.
func (p *Frames) PushAll(addrs []uint64, origin uint64) bool {
	n := len(p.free)
	if Checked() || p.lentN != 0 || len(addrs) > cap(p.free)-n {
		return false
	}
	free := p.free[n : n+len(addrs)]
	base := p.base
	origin += base
	inv, low, size := p.exact.inv, p.exact.low, p.exact.size
	for i, addr := range addrs {
		at := addr - origin
		if k := at * inv; k >= size || k&low != 0 {
			return false
		}
		free[i] = at + base
	}
	p.free = p.free[:n+len(addrs)]
	return true
}

// PushDescs is PushAll for the frames that descriptors point into.
func (p *Frames) PushDescs(descs []packetio.Desc) bool {
	n := len(p.free)
	if Checked() || p.lentN != 0 || len(descs) > cap(p.free)-n {
		return false
	}
	free := p.free[n : n+len(descs)]
	base, size, spacing := p.base, p.end-p.base, p.spacing
	for i := range descs {
		at := spacing.Base(descs[i].Addr)
		if at-base >= size {
			return false
		}
		free[i] = at
	}
	p.free = p.free[:n+len(descs)]
	return true
}

// Recycle returns the frames that descriptors point into, and refuses those Push
// would.
func (p *Frames) Recycle(descs []packetio.Desc) {
	if p.PushDescs(descs) {
		return
	}
	for _, d := range descs {
		p.Push(p.spacing.Base(d.Addr))
	}
}

// Top is the n frames Pop would remove, in the same order. They stay free.
func (p *Frames) Top(n int) []uint64 { return p.free[len(p.free)-n:] }

// Take is Pop without a copy: what it returns is good until a frame comes back. It returns
// nil if there are not n frames, which the caller has looked at before. It does not note
// that they are the caller's, so it is not for a pool that PopOwn is used on.
func (p *Frames) Take(n int) []uint64 {
	free := p.free
	left := len(free) - n
	if uint(left) > uint(len(free)) { // n is negative, or more than there are
		return nil
	}
	p.markTaken(free[left:])
	p.free = free[:left]
	return free[left:]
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
