// Package queue holds the frame-ownership logic of the DPDK backend, with no
// cgo and no DPDK in sight.
//
// Everything that decides who owns a frame lives here: what Alloc may hand out,
// what Transmit accepts, when a frame goes back on the free list, and which
// free list it goes back to. That is the part of a backend where the bugs are --
// a frame in two places at once is invisible in every counter -- so it is the
// part written against a fake driver and tested without hardware.
//
// The driver appears as the PMD interface, and in production as a DescSender, a
// FrameSender, a Copier, a DescReceiver and an IntoReceiver too, which do the work
// around a burst in C as well. Each call is one cgo call per batch. In the tests the
// driver is a Go type that behaves like a real poll-mode driver, including the awkward
// parts: taking a prefix of a burst rather than all of it, freeing transmitted buffers
// only when it feels like it, and pulling receive buffers out of a pool in
// all-or-nothing bulks.
package queue

import (
	"fmt"
	"sync/atomic"

	"github.com/atoonk/packetio/dpdk/internal/count"
)

// Ring is one of the two arrays that stand between the PMD and this backend's
// free list: the supply, which Go fills and the driver drains, and the
// returned, which the driver fills and Go drains. Each holds mbuf addresses.
//
// Each ring has exactly one producer and one consumer. They mostly take turns on the
// queue's own thread, because a driver only touches a ring from inside a burst call.
// But virtio-user refills a queue and frees what it held on another thread when it
// reconnects, so the two may meet at any time.
//
// Each index has exactly one writer: the queue moves the supply's tail and the returned
// ring's head, in Go or in burst.c, and the driver moves the other two. The writer
// publishes its index with an atomic store, once for a whole batch and after it is done
// with the entries. The other side loads it, once as well, before it touches any. That
// is what acquire and release are in shim.c and burst.c. Its own index a side may read
// as it is.
//
// In the real backend the backing array is C memory the mempool ops write to, viewed
// from Go as a slice, and so are the indices, which is why they are pointers. Nothing in
// this type cares which it is.
type Ring struct {
	buf  []uint64
	mask uint32
	head *uint32      // consumer: the next slot to read
	tail *uint32      // producer: the next slot to write
	at   *count.Index // both, and what did not fit
}

// NewRing builds a ring holding capacity addresses, which must be a power of
// two so that wrapping is a mask. Sizing is the caller's problem and is not a
// tuning knob: a ring too small to hold everything the driver may hand back
// loses frames, so the backend sizes both from the queue depth at Open and
// never grows them on the packet path.
func NewRing(capacity int) (*Ring, error) {
	if capacity <= 0 || capacity&(capacity-1) != 0 {
		return nil, fmt.Errorf("dpdk: a ring of %d entries, which must be a power of two", capacity)
	}
	return NewRingOver(make([]uint64, capacity), new(count.Index))
}

// NewRingOver builds a ring over memory and indices the caller already has,
// which is how the real backend shares one with the mempool ops in C.
func NewRingOver(buf []uint64, at *count.Index) (*Ring, error) {
	if len(buf) == 0 || len(buf)&(len(buf)-1) != 0 {
		return nil, fmt.Errorf("dpdk: a ring of %d entries, which must be a power of two", len(buf))
	}
	if at == nil {
		return nil, fmt.Errorf("dpdk: a ring without its indices")
	}
	return &Ring{buf: buf, mask: uint32(len(buf) - 1), head: &at.Head, tail: &at.Tail, at: at}, nil
}

// Raw is the array and the indices, for the C side.
func (r *Ring) Raw() (buf []uint64, at *count.Index) { return r.buf, r.at }

// Overflowed is whether the driver has freed something that did not fit.
func (r *Ring) Overflowed() bool { return atomic.LoadUint32(&r.at.Lost) != 0 }

// Len is how many addresses are waiting. For the consumer they are there to be read.
func (r *Ring) Len() int { return int(atomic.LoadUint32(r.tail) - atomic.LoadUint32(r.head)) }

// Cap is how many addresses the ring can hold at once.
func (r *Ring) Cap() int { return len(r.buf) }

// Room is how many more addresses there is space for. For the producer it is free to be
// written.
func (r *Ring) Room() int { return len(r.buf) - r.Len() }

// Push adds addresses and returns how many it took, always a prefix. A short
// return means the ring is full, which for the returned ring would mean losing
// a frame -- so the backend sizes it so that cannot happen and counts it if it
// does.
func (r *Ring) Push(addrs []uint64) int {
	n := min(len(addrs), r.Room())
	a, b := r.back(n)
	copy(b, addrs[copy(a, addrs):])
	r.add(n)
	return n
}

// PushOne adds one address and reports whether there was room.
func (r *Ring) PushOne(addr uint64) bool {
	if r.Room() == 0 {
		return false
	}
	r.buf[*r.tail&r.mask] = addr
	r.add(1)
	return true
}

// Pop removes up to n addresses, appending them to dst, and returns the grown
// slice. It allocates nothing when dst has the capacity.
func (r *Ring) Pop(n int, dst []uint64) []uint64 {
	n = min(n, r.Len())
	a, b := r.front(n)
	dst = append(append(dst, a...), b...)
	r.drop(n)
	return dst
}

// front is the first n addresses, which are there according to Len and stay in the ring
// until drop. b is what follows a where the ring wraps, and mostly empty.
func (r *Ring) front(n int) (a, b []uint64) { return r.pieces(*r.head, n) }

// drop removes the first n addresses, which nobody reads any more.
func (r *Ring) drop(n int) { atomic.StoreUint32(r.head, *r.head+uint32(n)) }

// back is the space for n more addresses, which is there according to Room, in two
// pieces like front. They are in the ring from add on.
func (r *Ring) back(n int) (a, b []uint64) { return r.pieces(*r.tail, n) }

// add makes the n addresses that were written to back part of the ring.
func (r *Ring) add(n int) { atomic.StoreUint32(r.tail, *r.tail+uint32(n)) }

func (r *Ring) pieces(from uint32, n int) (a, b []uint64) {
	at := int(from & r.mask)
	k := min(n, len(r.buf)-at)
	return r.buf[at : at+k], r.buf[:n-k]
}

// PopBulk removes exactly n addresses into dst, or none at all, and reports
// whether it did.
//
// All or nothing, because that is what rte_mempool_get_bulk promises the driver
// and what the driver relies on: mlx5's vectorised receive path asks for a
// whole replenishment batch and treats a short answer as no answer, dropping
// packets rather than taking what there is. A supply that hands out a partial
// bulk would be a subtly different pool from the one DPDK expects.
func (r *Ring) PopBulk(dst []uint64, n int) bool {
	if r.Len() < n {
		return false
	}
	a, b := r.front(n)
	copy(dst[copy(dst, a):], b)
	r.drop(n)
	return true
}
