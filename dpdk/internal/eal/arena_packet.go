//go:build linux && cgo && dpdk && (amd64 || arm64)

package eal

/*
#include "shim.h"
#include "arena.h"
*/
import "C"

import (
	"sync/atomic"
	"unsafe"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/internal/pool"
)

// PacketBurst is the room that Receive needs, and the longest burst, and PacketBatch the most that Send sends.
const (
	PacketBurst = C.PIO_ARENA_BURST
	PacketBatch = C.PIO_ARENA_BATCH
)

// ArenaPacket says where in its frame a packet is. An arena has one for each frame, and packets go to and
// fro as numbers of frames. Such a number means nothing in another arena.
//
// Send looks at Offset and Length only. As long as the caller has the frame, the others are its own.
type ArenaPacket struct {
	Offset, Length uint16 // from the start of the frame's buffer
	Tag            uint16 // of a packet that was received: what SetTag has said
	Options        uint16 // of such a packet: packetio.OptL3ChecksumOK and OptChecksumOK, with Booking.Checksums
	User           uint64 // 0 for such a packet
}

// C reads and writes an ArenaPacket as its pio_packet. If they differ, one of these is negative and the
// package does not compile.
const (
	_ = -uint(unsafe.Sizeof(ArenaPacket{}) ^ C.sizeof_struct_pio_packet)
	_ = -uint(unsafe.Offsetof(ArenaPacket{}.Offset) ^ unsafe.Offsetof(C.struct_pio_packet{}.offset))
	_ = -uint(unsafe.Offsetof(ArenaPacket{}.Length) ^ unsafe.Offsetof(C.struct_pio_packet{}.length))
	_ = -uint(unsafe.Offsetof(ArenaPacket{}.Tag) ^ unsafe.Offsetof(C.struct_pio_packet{}.tag))
	_ = -uint(unsafe.Offsetof(ArenaPacket{}.Options) ^ unsafe.Offsetof(C.struct_pio_packet{}.options))
	_ = -uint(unsafe.Offsetof(ArenaPacket{}.User) ^ unsafe.Offsetof(C.struct_pio_packet{}.user))
	_ = -uint(packetio.OptChecksumOK ^ C.PIO_PACKET_CHECKSUM_OK)
	_ = -uint(packetio.OptL3ChecksumOK ^ C.PIO_PACKET_L3_CHECKSUM_OK)
)

// Packets is the table of what is in each frame, by its number. It is there until Free, and must not be
// touched after that.
func (a *Arena) Packets() []ArenaPacket {
	if a.c == nil {
		return nil
	}
	return unsafe.Slice((*ArenaPacket)(unsafe.Pointer(C.pio_arena_packets(a.c))), a.frames)
}

// arenaQueue is one hardware queue of a port, of which the frames are in the arena. One goroutine uses all
// queues that a worker has in an arena, and the arena too, and nobody closes the port meanwhile.
//
// The packets are where they are: what a receive returns is the caller's, who sends it on any queue of the
// arena, or frees it. After a fault nothing of a call counts, and no frame may be used again.
//
// Nobody may be in a call, or make one, when the device closes: with its last device the arena may be freed.
// What a call finds closed or held is reported, but that is for finding the mistake.
type arenaQueue struct {
	a      *Arena
	closed atomic.Bool
	port   Port
	number int
	owner  uint8
}

// ArenaRx is a queue to receive from.
type ArenaRx struct {
	arenaQueue
	c C.struct_pio_arena_rx
}

// ArenaTx is a queue to send to.
type ArenaTx struct {
	arenaQueue
	c C.struct_pio_arena_tx
}

// Receive returns the frames of packets, and how many bytes the packets have together, until the driver has
// fewer than a burst left or as many packets came as there is room for, with those that were dropped.
// So with room for less than a burst it does nothing, and the driver gets no new buffers either. Packets says
// where in its frame each packet is.
func (q *ArenaRx) Receive(frames []uint32) (n int, bytes uint64, f *Fault) {
	if q.closed.Load() {
		return 0, 0, q.gone()
	}
	r := q.a.after(C.pio_arena_receive(&q.c, (*C.uint32_t)(unsafe.SliceData(frames)), C.uint32_t(len(frames))))
	return int(r.n), uint64(r.bytes), faultOf(r.fault)
}

// Send sends the packets in the first of these frames, PacketBatch at most, and returns how many, and how
// many bytes they have together. The others are the caller's as before. If one of them cannot be sent as Packets
// has it, bad is its place in frames, and none was sent. Otherwise bad is -1. A frame that is not the caller's
// is a fault, as it is to Release.
func (q *ArenaTx) Send(frames []uint32) (n, bad int, bytes uint64, f *Fault) {
	if q.closed.Load() {
		return 0, -1, 0, q.gone()
	}
	r := q.a.after(C.pio_arena_send(&q.c, (*C.uint32_t)(unsafe.SliceData(frames)), C.uint32_t(min(len(frames), PacketBatch))))
	return int(r.n), int(r.bad) - 1, uint64(r.bytes), faultOf(r.fault)
}

func (q *arenaQueue) gone() *Fault { return &Fault{Reason: FaultClosed, Port: int(q.port), Frame: -1} }

// SetTag is what Receive writes into each packet's Tag from now on.
func (q *ArenaRx) SetTag(tag uint16) { q.c.tag = C.uint16_t(tag) }

// Dropped is how many received packets were not one buffer with something in it. Receive never returns such a
// packet, nor a part of it. Of a call that ends with a fault those count that it had looked at by then.
func (q *ArenaRx) Dropped() uint64 { return uint64(q.c.dropped) }

// Number is the queue's number on its port.
func (q *arenaQueue) Number() int { return q.number }

// Owner is the queue's number as the owner of a frame. It is for tests.
func (q *arenaQueue) Owner() uint8 { return q.owner }

// Out is how many frames the queue has. After the device is closed there are none, and another queue may have its
// number.
func (q *arenaQueue) Out() int {
	if q.a.c == nil || q.closed.Load() {
		return 0
	}
	return int(C.pio_arena_out(q.a.c, C.uint8_t(q.owner)))
}

// after is the end of every call for packets. The checked build looks at the whole arena.
func (a *Arena) after(r C.struct_pio_arena_result) C.struct_pio_arena_result {
	if r.fault == 0 && pool.Checked() {
		if w := C.pio_arena_audit(a.c); w != 0 {
			return C.struct_pio_arena_result{fault: w}
		}
	}
	return r
}

// Alloc takes free frames for the caller, as many as there are and fit, and returns how many. Their entries in
// Packets have a length of 0 and an offset with the usual headroom, and Send does not take them until the
// caller has said how long the packet is.
//
// It leaves nothing for the receive queues, which need free frames too: with none their cards drop what arrives.
func (a *Arena) Alloc(frames []uint32) (int, *Fault) {
	if a.c == nil {
		return 0, a.gone()
	}
	r := a.after(C.pio_arena_alloc(a.c, (*C.uint32_t)(unsafe.SliceData(frames)), C.uint32_t(len(frames))))
	return int(r.n), faultOf(r.fault)
}

// Release frees frames of the caller's.
func (a *Arena) Release(frames []uint32) *Fault {
	if a.c == nil {
		return a.gone()
	}
	w := C.pio_arena_release(a.c, (*C.uint32_t)(unsafe.SliceData(frames)), C.uint32_t(len(frames)))
	return faultOf(a.after(C.struct_pio_arena_result{fault: w}).fault)
}

// Recover is for a caller that has lost track, after a panic: all it has except for kept is freed. It
// returns how many frames that were.
func (a *Arena) Recover(kept []uint32) (int, *Fault) {
	if a.c == nil {
		return 0, a.gone()
	}
	r := a.after(C.pio_arena_recover(a.c, (*C.uint32_t)(unsafe.SliceData(kept)), C.uint32_t(len(kept))))
	return int(r.n), faultOf(r.fault)
}

// Audit compares every count with the owners of the frames, and returns the arena's fault.
func (a *Arena) Audit() *Fault {
	if a.c == nil {
		return a.gone()
	}
	return faultOf(C.pio_arena_audit(a.c))
}
