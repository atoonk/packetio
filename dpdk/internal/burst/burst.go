//go:build linux && cgo && dpdk && (amd64 || arm64)

// Package burst is the part of the packet path that runs in C.
//
// The rest is Go, in the queue package, which also has a Go version of
// everything here: the two are held to the same behaviour by its tests.
package burst

/*
#cgo CFLAGS: -I/usr/include/dpdk -Wall
#cgo amd64 CFLAGS: -I/usr/include/x86_64-linux-gnu/dpdk
#cgo arm64 CFLAGS: -I/usr/include/aarch64-linux-gnu/dpdk
#cgo LDFLAGS: -lrte_ethdev -lrte_mbuf -lrte_mempool -lrte_eal
#include "burst.h"
*/
import "C"

import (
	"unsafe"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk/internal/count"
	"github.com/atoonk/packetio/dpdk/internal/mbuf"
	"github.com/atoonk/packetio/internal/pool"
)

// C reads and writes packetio.Desc directly, so the two have to agree. If they
// do not, one of these constants is negative and the package does not compile.
const (
	_ = -uint(unsafe.Sizeof(packetio.Desc{}) ^ C.sizeof_struct_pio_desc)
	_ = -uint(unsafe.Offsetof(packetio.Desc{}.Addr) ^ unsafe.Offsetof(C.struct_pio_desc{}.addr))
	_ = -uint(unsafe.Offsetof(packetio.Desc{}.Len) ^ unsafe.Offsetof(C.struct_pio_desc{}.len))
	_ = -uint(unsafe.Offsetof(packetio.Desc{}.Options) ^ unsafe.Offsetof(C.struct_pio_desc{}.options))
	_ = -uint(unsafe.Sizeof(count.Tx{}) ^ C.sizeof_struct_pio_tx_count)
	_ = -uint(unsafe.Offsetof(count.Tx{}.Packets) ^ unsafe.Offsetof(C.struct_pio_tx_count{}.packets))
	_ = -uint(unsafe.Offsetof(count.Tx{}.Bytes) ^ unsafe.Offsetof(C.struct_pio_tx_count{}.bytes))
	_ = -uint(unsafe.Offsetof(count.Tx{}.Batches) ^ unsafe.Offsetof(C.struct_pio_tx_count{}.batches))
	_ = -uint(unsafe.Offsetof(count.Tx{}.Completed) ^ unsafe.Offsetof(C.struct_pio_tx_count{}.completed))
	_ = -uint(unsafe.Offsetof(count.Tx{}.InFlight) ^ unsafe.Offsetof(C.struct_pio_tx_count{}.in_flight))
	_ = -uint(unsafe.Sizeof(count.Index{}) ^ C.sizeof_struct_pio_index)
	_ = -uint(unsafe.Offsetof(count.Index{}.Tail) ^ unsafe.Offsetof(C.struct_pio_index{}.tail))
	_ = -uint(unsafe.Offsetof(count.Index{}.Lost) ^ unsafe.Offsetof(C.struct_pio_index{}.lost))
	_ = -uint(count.Mixed ^ C.PIO_TX_MIXED)
	_ = -uint(count.Freed ^ C.PIO_TX_FREED)
	_ = -uint(count.TooMany ^ C.PIO_TX_TOO_MANY)
	_ = -uint(count.Excess ^ C.PIO_TX_EXCESS)
	_ = -uint(packetio.OptContinued ^ C.PIO_OPT_CONTINUED)
	_ = -uint(packetio.OptChecksumOK ^ C.PIO_OPT_CHECKSUM_OK)
	_ = -uint(packetio.OptL3ChecksumOK ^ C.PIO_OPT_L3_CHECKSUM_OK)
)

// queueSize is what a Tx or an Rx takes in memory. C writes its results into
// them on every call, and a device allocates those of all its queues one after
// another, so without the padding one queue's results share a cache line with
// the next queue's and two processors keep taking it from each other. An even
// number of lines, because processors fetch lines in pairs.
const queueSize = 256

// A struct that no longer fits makes the length of its padding negative, which
// does not compile, and neither does any other size than queueSize.
const (
	_ = -uint(unsafe.Sizeof(Tx{}) ^ queueSize)
	_ = -uint(unsafe.Sizeof(Rx{}) ^ queueSize)
	_ = -uint(unsafe.Sizeof(RxInto{}) ^ queueSize)
)

// framesOf is the size bytes of frames at region, laid out as l.
func framesOf(region uint64, size int, l mbuf.Layout) C.struct_pio_frames {
	return C.struct_pio_frames{
		region: C.uint64_t(region), region_len: C.uint64_t(size),
		stride:   C.uint64_t(l.Stride),
		inv:      C.uint64_t(pool.Reciprocal(l.Stride)),
		mbuf_off: C.uint32_t(l.MbufOffset(0)),
		buf_off:  C.uint32_t(l.BufferOffset(0)),
		buf_len:  C.uint32_t(l.BufferLen()),
	}
}

// Tx sends descriptors on one hardware queue. It is used by one goroutine at a
// time, like the queue it belongs to.
type Tx struct {
	// What is left of queueSize. It comes first because Go adds a word to a struct whose
	// last field is empty, as this one is when nothing is left.
	_ [queueSize - C.sizeof_struct_pio_tx]byte
	c C.struct_pio_tx
}

// NewTx describes a hardware queue whose frames are in the size bytes at
// region, laid out as l, and are freed into the mempool at poolVA.
func NewTx(port, index uint16, region uint64, size int, l mbuf.Layout, poolVA uint64) *Tx {
	return &Tx{c: C.struct_pio_tx{
		f: framesOf(region, size, l), pool: C.uint64_t(poolVA),
		port: C.uint16_t(port), queue: C.uint16_t(index), most: C.UINT16_MAX,
	}}
}

// SendDescs implements queue.DescSender.
func (t *Tx) SendDescs(descs []packetio.Desc, scratch []uint64, out int) (valid, sent int, bytes uint64, fault count.Fault) {
	if len(descs) == 0 || len(scratch) < len(descs) {
		return 0, 0, 0, 0
	}
	C.pio_tx_send(&t.c, (*C.struct_pio_desc)(unsafe.Pointer(&descs[0])),
		C.uint32_t(len(descs)), (*C.uint64_t)(unsafe.Pointer(&scratch[0])), C.uint32_t(out))
	return int(t.c.valid), int(t.c.sent), uint64(t.c.bytes), count.Fault(t.c.fault)
}

// SendFrames implements queue.FrameSender.
func (t *Tx) SendFrames(frames []uint64, lens []uint32, scratch []uint64, c *count.Tx) (sent int, fault count.Fault) {
	if len(frames) == 0 || len(lens) < len(frames) || len(scratch) < len(frames) {
		return 0, 0
	}
	sent = int(C.pio_tx_frames(&t.c, (*C.uint64_t)(unsafe.Pointer(&frames[0])),
		(*C.uint32_t)(unsafe.Pointer(&lens[0])), (*C.uint64_t)(unsafe.Pointer(&scratch[0])),
		C.uint32_t(len(frames)),
		(*C.struct_pio_tx_count)(unsafe.Pointer(c))))
	return sent, count.Fault(t.c.fault)
}

// Most sets how many packets the driver can be offered in one call.
func (t *Tx) Most(n int) { t.c.most = C.uint32_t(n) }

// Reuse tells the queue where the driver frees into, and CopyFrames which mbufs are the queue's
// own: size bytes from first on, as far apart as the frames. The caller keeps the ring for
// as long as this is used.
func (t *Tx) Reuse(returned []uint64, at *count.Index, first uint64, size int) {
	t.c.returned = C.uint64_t(uintptr(unsafe.Pointer(&returned[0])))
	t.c.index = C.uint64_t(uintptr(unsafe.Pointer(at)))
	t.c.mask = C.uint32_t(len(returned) - 1)
	t.c.own, t.c.starts = C.uint64_t(first), C.pio_starts_of(t.c.f.stride, C.uint64_t(size))
}

// CopyFrames implements queue.Copier.
func (t *Tx) CopyFrames(mem []byte, from []packetio.Desc, reuse int, frames, scratch []uint64, c *count.Tx) (valid, sent int, fault count.Fault, ok bool) {
	n := reuse + len(frames)
	if n == 0 {
		return 0, 0, 0, true
	}
	if reuse > 0 && t.c.returned == 0 {
		return 0, 0, 0, false // Reuse was not called
	}
	// Whatever is wrong with mem or from, C has to run: the caller looks for all frames
	// in scratch afterwards. It touches no memory that an entry is not inside of.
	_, _ = from[n-1], scratch[n-1]
	sent = int(C.pio_tx_copy(&t.c, (*C.uint8_t)(unsafe.Pointer(unsafe.SliceData(mem))), C.uint64_t(len(mem)),
		(*C.struct_pio_desc)(unsafe.Pointer(&from[0])), C.uint32_t(reuse),
		(*C.uint64_t)(unsafe.Pointer(unsafe.SliceData(frames))), C.uint32_t(n),
		(*C.uint64_t)(unsafe.Pointer(&scratch[0])), (*C.struct_pio_tx_count)(unsafe.Pointer(c))))
	if t.c.valid == C.UINT32_MAX {
		return 0, 0, 0, false
	}
	return int(t.c.valid), sent, count.Fault(t.c.fault), true
}

// Rx receives descriptors on one hardware queue, for one goroutine at a time.
type Rx struct {
	c C.struct_pio_rx
	_ [queueSize - C.sizeof_struct_pio_rx]byte
}

// NewRx describes a hardware queue whose own frames, and nothing else, are the size
// bytes that begin first bytes into the region, which is at address region. They are laid
// out as l.
func NewRx(port, index uint16, region uint64, first, size int, l mbuf.Layout) *Rx {
	return &Rx{c: C.struct_pio_rx{
		f:     framesOf(region+uint64(first), size, l),
		first: C.uint64_t(first),
		port:  C.uint16_t(port), queue: C.uint16_t(index),
	}}
}

// RecvDescs implements queue.DescReceiver.
func (r *Rx) RecvDescs(out []packetio.Desc, scratch []uint64) (n, refused int, bytes uint64, tooMany bool) {
	if len(out) == 0 || len(scratch) < len(out) {
		return 0, 0, 0, false
	}
	C.pio_rx_recv(&r.c, (*C.struct_pio_desc)(unsafe.Pointer(&out[0])),
		C.uint32_t(len(out)), (*C.uint64_t)(unsafe.Pointer(&scratch[0])))
	return int(r.c.n), int(r.c.refused), uint64(r.c.bytes), r.c.too_many != 0
}

// RxInto receives into the caller's memory on one hardware queue, for one goroutine
// at a time.
type RxInto struct {
	c C.struct_pio_rx_into
	_ [queueSize - C.sizeof_struct_pio_rx_into]byte
}

// NewRxInto describes a hardware queue whose own frames, and nothing else, are in
// the size bytes at region, laid out as l. The driver takes its buffers from the
// ring made of supply and at, and frees those it does not use into the ring that returned
// is of. The caller keeps all three for as long as this is used.
func NewRxInto(port, index uint16, region uint64, size int, l mbuf.Layout, supply []uint64, at, returned *count.Index) *RxInto {
	return &RxInto{c: C.struct_pio_rx_into{
		f:        framesOf(region, size, l),
		starts:   C.pio_starts_of(C.uint64_t(l.Stride), C.uint64_t(size)),
		supply:   C.uint64_t(uintptr(unsafe.Pointer(&supply[0]))),
		index:    C.uint64_t(uintptr(unsafe.Pointer(at))),
		returned: C.uint64_t(uintptr(unsafe.Pointer(returned))),
		mask:     C.uint32_t(len(supply) - 1),
		port:     C.uint16_t(port), queue: C.uint16_t(index),
	}}
}

// CopyBurst implements queue.IntoReceiver.
func (r *RxInto) CopyBurst(mem []byte, into []packetio.Desc, scratch []uint64, out int) count.Into {
	if len(into) == 0 || len(scratch) == 0 {
		return count.Into{}
	}
	if len(mem) == 0 {
		return count.Into{Bad: true}
	}
	C.pio_rx_copy(&r.c, (*C.uint8_t)(unsafe.Pointer(&mem[0])), C.uint64_t(len(mem)),
		(*C.struct_pio_desc)(unsafe.Pointer(&into[0])), C.uint64_t(len(into)),
		C.uint32_t(min(len(into), len(scratch))), C.uint32_t(max(out, 0)), (*C.uint64_t)(unsafe.Pointer(&scratch[0])))
	return count.Into{Bad: r.c.bad != 0, Got: int(r.c.got), Seen: int(r.c.seen), N: int(r.c.n),
		TooLong: int(r.c.too_long), Excess: r.c.excess != 0, TooMany: r.c.too_many != 0, Bytes: uint64(r.c.bytes)}
}

// FrameOfDiffers is the first of so many frames, stride apart, whose start the C
// half gets wrong, or frames if it gets none wrong. Only tests call it.
func FrameOfDiffers(stride int, inv uint64, frames int) int {
	return int(C.pio_frame_of_differs(C.uint64_t(stride), C.uint64_t(inv), C.uint64_t(frames)))
}

// NoStart says whether off is anything but the start of one of the frames, stride apart, in
// size bytes of whole frames. Only tests call it.
func NoStart(stride int, size, off uint64) bool {
	return C.pio_no_start_at(C.uint64_t(stride), C.uint64_t(size), C.uint64_t(off)) != 0
}
