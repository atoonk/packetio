//go:build linux && cgo && dpdk && (amd64 || arm64)

package queue

import (
	"math/rand"
	"runtime"
	"syscall"
	"testing"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk/internal/burst"
	"github.com/atoonk/packetio/dpdk/internal/burst/fakeport"
	"github.com/atoonk/packetio/dpdk/internal/count"
	"github.com/atoonk/packetio/dpdk/internal/mbuf"
)

// C finds the start of a frame without a division, and has to agree with one everywhere:
// around each border of the memory, around zero, where the multiplication wraps, and on
// whatever else there is.
func TestStartOfAFrameInC(t *testing.T) {
	rnd := rand.New(rand.NewSource(1))
	check := func(stride int, size, off uint64) {
		if want := off >= size || off%uint64(stride) != 0; burst.NoStart(stride, size, off) != want {
			t.Fatalf("%d apart in %#x bytes, at %#x: %v, want %v", stride, size, off, !want, want)
		}
	}
	for _, stride := range []int{64, 192, 512, 2048, 2112, 2176, 4096, 4160, 4224, 9280, 10304, 1 << 16, 1<<16 + 64} {
		s := uint64(stride)
		for _, frames := range []uint64{1, 2, 3, 1000, 1 << 21} {
			size := frames * s
			wraps := ^uint64(0)/s + 1 // so many frames are 2^64 bytes or just more
			for _, at := range []uint64{0, s, size, 1 << 32, 1 << 63, -size, -s, wraps * s, (wraps + frames) * s, wraps / 2 * s} {
				for _, by := range []uint64{0, 1, 8, 63, 64, 65, 128, s / 2, s - 64, s - 1} {
					check(stride, size, at+by)
					check(stride, size, at-by)
				}
			}
			for range 2000 {
				check(stride, size, rnd.Uint64()>>rnd.Intn(64))
				check(stride, size, rnd.Uint64()*s)
				check(stride, size, uint64(rnd.Int63n(int64(frames)))*s)
			}
		}
	}
}

// foreign is the addresses that are not an mbuf of the frames at first, size bytes of them:
// next to every border, before and behind the memory, and as far away as there is.
func foreign(first, size, stride uint64) []uint64 {
	var vas []uint64
	for _, at := range []uint64{first, first + size - stride, first + size, 0, 1 << 63} {
		for _, by := range []uint64{0, 1, 8, 64, stride - 1, stride} {
			for _, va := range []uint64{at + by, at - by} {
				if off := va - first; off >= size || off%stride != 0 {
					vas = append(vas, va)
				}
			}
		}
	}
	return append(vas, first+size-1, first-size, first+1<<32, first-1<<32, ^uint64(0))
}

// pin keeps what C knows only by its address where it is, until the function it returns is called.
func pin(pointers ...any) (unpin func()) {
	p := new(runtime.Pinner)
	for _, v := range pointers {
		p.Pin(v)
	}
	return p.Unpin
}

// A driver may give any address at all. Only the mbufs of the queue's frames are read, from the
// first to the last, and also with memory that ends where addresses do.
func TestReceiveIntoAtTheBorders(t *testing.T) {
	const frames = 8
	r := newRigC(t, frames)
	stride, size := uint64(r.l.Stride), uint64(len(r.region))
	mem, into := make([]byte, 64*4), make([]packetio.Desc, 4)
	receive := func(region uint64, vas ...uint64) count.Into {
		for i := range into {
			into[i] = packetio.Desc{Addr: uint64(i * 64), Len: 64}
		}
		ring, at, returned := make([]uint64, 16), new(count.Index), new(count.Index)
		defer pin(&ring[0], at, returned)()
		rx := burst.NewRxInto(fakeport.Port(), 0, region, len(r.region), r.l, ring, at, returned)
		fakeport.Give(vas)
		return rx.CopyBurst(mem, into, make([]uint64, 4), frames)
	}
	for i := range frames {
		mbuf.PrepareTx(r.region, r.l.MbufOffset(i*r.l.Stride), poolA, 0, 60)
	}
	first := r.regionVA + uint64(r.l.MbufOffset(0))
	last := first + size - stride
	if got, want := receive(r.regionVA, first, last), (count.Into{Got: 2, Seen: 2, N: 2, Bytes: 120}); got != want {
		t.Errorf("the first and the last: %+v, want %+v", got, want)
	}
	for _, va := range foreign(first, size, stride) {
		if got, want := receive(r.regionVA, first, va, last), (count.Into{Got: 3, Seen: 1, N: 1, Bytes: 60}); got != want {
			t.Errorf("%#x with the first at %#x: %+v, want %+v", va, first, got, want)
		}
	}
	top := -size // nothing is there, so one that is let through is a crash
	for _, va := range foreign(top+uint64(r.l.MbufOffset(0)), size, stride) {
		if got, want := receive(top, va), (count.Into{Got: 1}); got != want {
			t.Errorf("%#x with memory from %#x to the end: %+v, want %+v", va, top, got, want)
		}
	}
}

// The same for what the driver frees, where the next packets are copied to.
func TestTransmitFromAtTheBorders(t *testing.T) {
	const frames = 8
	r := newRigC(t, frames)
	stride, size := uint64(r.l.Stride), uint64(len(r.region))
	mem := make([]byte, 60)
	send := func(first uint64, va uint64) (int, bool) {
		ring, at, s := make([]uint64, 16), &count.Index{Tail: 1}, TxStats{}
		defer pin(&ring[0], at)()
		ring[0] = va
		tx := burst.NewTx(fakeport.Port(), 0, r.regionVA, len(r.region), r.l, poolA)
		tx.Reuse(ring, at, first, int(size))
		fakeport.Accept(1)
		_, sent, _, ok := tx.CopyFrames(mem, some(1), 1, nil, make([]uint64, 1), &s.Tx)
		if ok != (at.Head == 1) {
			t.Errorf("%#x: taken %v, and the ring's head is %d", va, ok, at.Head)
		}
		return sent, ok
	}
	first := r.regionVA + uint64(r.l.MbufOffset(0))
	for _, va := range []uint64{first, first + size - stride} {
		if sent, ok := send(first, va); sent != 1 || !ok {
			t.Errorf("%#x, one of its own: %d sent, %v", va, sent, ok)
		}
	}
	for _, from := range []uint64{first, -size + uint64(r.l.MbufOffset(0)), -size} {
		for _, va := range foreign(from, size, stride) {
			if sent, ok := send(from, va); sent != 0 || ok {
				t.Errorf("%#x with the first at %#x: %d sent, %v", va, from, sent, ok)
			}
		}
	}
}

// Packets that begin with the first byte of the memory or end with its last one are sent,
// up to as long as a frame carries. TestTransmitFromStopsAtABadEntry has those a byte further.
func TestTransmitFromUpToTheLastByte(t *testing.T) {
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		most := build(t, 1).l.MaxPacket()
		for _, size := range []int{1, 60, most - 1, most, most + 1, 3 * most} {
			mem := make([]byte, size)
			rand.New(rand.NewSource(int64(size))).Read(mem)
			for _, n := range []int{1, min(size, 60), min(size, most)} {
				r := build(t, 8)
				r.pmd.watch = true
				q := r.tx(t, poolA, 0, 8, 8)
				from := []packetio.Desc{{Addr: 0, Len: uint32(n)}, {Addr: uint64(size - n), Len: uint32(n)}}
				if sent, err := q.TransmitFrom(mem, from); sent != 2 || err != nil {
					t.Errorf("%d of %d bytes: %d sent, %v", n, size, sent, err)
					continue
				}
				if b := r.pmd.sentBytes; string(b[0]) != string(mem[:n]) || string(b[1]) != string(mem[size-n:]) {
					t.Errorf("%d of %d bytes: other bytes were sent", n, size)
				}
			}
		}
	})
}

// Packets behind the first 4 GB of the memory are sent like any other. Only the pages that
// are touched exist.
func TestTransmitFromFarIntoTheMemory(t *testing.T) {
	const size = 5 << 30
	mem, err := syscall.Mmap(-1, 0, size, syscall.PROT_READ|syscall.PROT_WRITE,
		syscall.MAP_PRIVATE|syscall.MAP_ANON|syscall.MAP_NORESERVE)
	if err != nil {
		t.Skip(err)
	}
	defer syscall.Munmap(mem)
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		r := build(t, 8)
		r.pmd.watch = true
		q := r.tx(t, poolA, 0, 8, 8)
		from := []packetio.Desc{{Addr: 1<<32 - 30, Len: 60}, {Addr: 1<<32 + 64, Len: 60}, {Addr: size - 60, Len: 60}}
		for i, d := range from {
			mem[d.Addr], mem[d.Addr+59] = byte(i+1), byte(i+11)
		}
		if n, err := q.TransmitFrom(mem, from); n != 3 || err != nil {
			t.Fatalf("%d sent, %v", n, err)
		}
		for i, b := range r.pmd.sentBytes {
			if len(b) != 60 || b[0] != byte(i+1) || b[59] != byte(i+11) {
				t.Errorf("packet %d: %x", i, b)
			}
		}
		if n, err := q.TransmitFrom(mem, []packetio.Desc{{Addr: size - 59, Len: 60}}); n != 0 || err == nil {
			t.Errorf("a byte beyond the end: %d sent, %v", n, err)
		}
	})
}
