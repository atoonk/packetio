//go:build linux && cgo && dpdk && (amd64 || arm64)

package eal

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk/internal/burst"
	"github.com/atoonk/packetio/dpdk/internal/burst/fakeport"
	"github.com/atoonk/packetio/dpdk/internal/count"
	"github.com/atoonk/packetio/dpdk/internal/mbuf"
	"github.com/atoonk/packetio/dpdk/internal/queue"
)

// These tests are about receiving into the caller's memory, above all from a driver
// that delivers what C leaves to Go. The mempool, its rings and the C loop are the
// real ones; only the driver's burst is pretend.
//
// What each call has to do comes from a list of what was delivered, not from a
// second implementation, and after each call every frame is looked for.

const (
	intoFrames = 96 // the queue's own
	intoFirst  = 10 // the frames before and after them are another queue's
	intoRing   = 128
	intoDepth  = 64
	intoSlot   = 2048 // the distance of the caller's buffers
)

// What the driver delivers.
type kind int

const (
	good       kind = iota
	chained         // several buffers, all of them ours
	badLength       // a packet that is not inside its buffer
	noSegments      // the kinds from here on mean that a frame is lost
	chainShort
	chainLong
	chainForeign
	foreign
	sibling  // the mbuf of another queue's frame
	interior // an address inside one of our frames that is not its mbuf
	kinds
)

func (k kind) fatal() bool { return k >= noSegments }

func (k kind) String() string {
	return [...]string{"good", "chained", "bad length", "no segments", "chain too short", "chain too long",
		"chain with a foreign segment", "foreign", "another queue's", "inside a frame"}[k]
}

type arrival struct {
	kind
	va   uint64
	segs []uint64 // our frames it is made of
	data []byte   // of a good one
	opts uint32
}

// fakeDriver is the pretend port, for the Go twin of the C loop.
type fakeDriver struct{}

func (fakeDriver) TxBurst([]uint64) int { panic("not here") }
func (fakeDriver) RxBurst(out []uint64) int {
	if fakeDriverBefore != nil {
		fakeDriverBefore()
	}
	return fakeport.RxBurst(out)
}
func (fakeDriver) Poke(int) bool { return true }

// fakeDriverBefore is called before each burst.
var fakeDriverBefore func()

// watched counts what C left to Go.
type watched struct {
	*burst.RxInto
	left   uint64
	before func() // called before each burst
}

func (w *watched) CopyBurst(mem []byte, into []packetio.Desc, scratch []uint64, out int) count.Into {
	if w.before != nil {
		w.before()
	}
	r := w.RxInto.CopyBurst(mem, into, scratch, out)
	w.left += uint64(r.Got - r.Seen)
	return r
}

// intoRig is one receive queue, its caller's memory and its driver.
type intoRig struct {
	t    testing.TB
	rnd  *rand.Rand
	r    *Region
	l    mbuf.Layout
	m    *Mempool
	q    *queue.Rx
	c    *watched // nil in Go
	inC  bool
	tail uint32 // of the supply when the queue was new
	mem  []byte // ends where a page begins that cannot be touched
	held []uint64
	wait []arrival // delivered by the hardware, not yet taken

	// what the counters have to be
	packets, bytes, batches, chained, badLen, foreign, tooLong, toGo uint64
	lost                                                             []uint64
	seen                                                             [kinds]int
	mixed, long, invalid, unposted, bounded                          int
}

// eachWay runs f with the C loop and with its Go twin.
func eachWay(t *testing.T, f func(t *testing.T, x *intoRig)) {
	start(t)
	fakeport.Install()
	t.Cleanup(func() { fakeport.BurstMax(1 << 15); fakeport.Give(nil) })
	mem, err := syscall.Mmap(-1, 0, intoDepth*intoSlot+4096, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_ANON|syscall.MAP_PRIVATE)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { syscall.Munmap(mem) })
	if err := syscall.Mprotect(mem[intoDepth*intoSlot:], syscall.PROT_NONE); err != nil {
		t.Fatal(err)
	}
	for _, gap := range gaps() {
		for _, way := range []string{"C", "Go"} {
			t.Run(fmt.Sprintf("%s, gap %d", way, gap), func(t *testing.T) {
				l := layoutOf(2048, gap)
				r, err := ReserveRegion("pio_into_region", (2*intoFirst+intoFrames)*l.Stride, l.FrameSize, -1)
				if err != nil {
					t.Fatal(err)
				}
				defer r.Free()
				m, err := NewMempool("piointo", r, l, intoFirst, intoFrames, intoRing, -1)
				if err != nil {
					t.Fatal(err)
				}
				defer m.Free()
				x := &intoRig{t: t, rnd: rand.New(rand.NewSource(3)), r: r, l: l, m: m, inC: way == "C", mem: mem[:intoDepth*intoSlot]}
				x.open()
				f(t, x)
				if m.Drops() != 0 {
					t.Errorf("the mempool lost %d", m.Drops())
				}
			})
		}
	}
}

// open starts a new queue on the mempool, whose rings are empty.
func (x *intoRig) open() {
	x.t.Helper()
	x.m.Supply.Pop(x.m.Supply.Len(), nil)
	x.m.Returned.Pop(x.m.Returned.Len(), nil)
	// The indices only ever grow, and pass 2^32 one day.
	x.tail = 1<<32 - 200
	supply, at := x.m.Supply.Raw()
	_, returned := x.m.Returned.Raw()
	at.Head, at.Tail = x.tail, x.tail
	cfg := queue.Config{
		Region: x.r.Bytes, RegionVA: x.r.VA, Layout: x.l, PoolVA: x.m.VA,
		FirstFrame: intoFirst, Frames: intoFrames, Depth: intoDepth,
		Supply: x.m.Supply, Returned: x.m.Returned, SupplyResets: true, PMD: fakeDriver{},
	}
	if x.inC {
		x.c = &watched{RxInto: burst.NewRxInto(fakeport.Port(), 0, x.r.VA+uint64(intoFirst*x.l.Stride),
			intoFrames*x.l.Stride, x.l, supply, at, returned)}
		cfg.Into = x.c
	}
	q, err := queue.NewRx(cfg)
	if err != nil {
		x.t.Fatal(err)
	}
	x.q, x.held, x.wait, x.lost = q, nil, nil, nil
	x.packets, x.bytes, x.batches, x.chained, x.badLen, x.foreign, x.tooLong, x.toGo = 0, 0, 0, 0, 0, 0, 0, 0
	q.Fill(intoFrames)
}

// supplied is what is in the supply.
func (x *intoRig) supplied() []uint64 { return inRing(x.m.Supply) }

func inRing(r *queue.Ring) []uint64 {
	buf, at := r.Raw()
	var all []uint64
	for i := at.Head; i != at.Tail; i++ {
		all = append(all, buf[int(i)&(len(buf)-1)])
	}
	return all
}

func (x *intoRig) mbufOf(frame int) uint64 { return x.r.VA + uint64(x.l.MbufOffset(frame*x.l.Stride)) }

// take has the driver take n buffers, each ready for a packet.
func (x *intoRig) take(n int) {
	x.t.Helper()
	if n = min(n, x.m.Supply.Len()); n == 0 {
		return
	}
	// Whatever state a buffer is in, it is ready when the driver has it.
	for _, va := range x.supplied()[:n] {
		if x.rnd.Intn(4) == 0 {
			at, o := int(va-x.r.VA), mbuf.Offsets()
			x.rnd.Read(x.r.Bytes[at+o["rearm_data"]:][:8])
			x.rnd.Read(x.r.Bytes[at+o["pool"]:][:8])
			mbuf.SetNext(x.r.Bytes, at, x.rnd.Uint64())
		}
	}
	vas, ok := x.m.Take(n)
	if !ok {
		x.t.Fatalf("the supply has %d and does not give %d", x.m.Supply.Len(), n)
	}
	for _, va := range vas {
		at := int(va - x.r.VA)
		if b := x.r.Bytes; mbuf.NbSegs(b, at) != 1 || mbuf.Next(b, at) != 0 || mbuf.DataOff(b, at) != mbuf.Headroom || mbuf.Pool(b, at) != x.m.VA {
			x.t.Fatalf("the driver got a buffer that is not ready, at %#x", va)
		}
	}
	x.held = append(x.held, vas...)
}

func (x *intoRig) pop() uint64 {
	i := x.rnd.Intn(len(x.held))
	va := x.held[i]
	x.held[i] = x.held[len(x.held)-1]
	x.held = x.held[:len(x.held)-1]
	return va
}

// The lengths where the copy changes its method, and one to each side.
var edges = []int{1, 2, 15, 16, 17, 31, 32, 33, 48, 63, 64, 65, 96, 127, 128, 129, 130, 256, 1500}

// write fills in a received mbuf, as a driver does, with everything that nobody
// here reads at random. length 0 chooses one.
func (x *intoRig) write(va uint64, length int) (data []byte, opts uint32) {
	at, room := int(va-x.r.VA), x.l.BufferLen()
	off := x.rnd.Intn(200)
	if length == 0 && x.rnd.Intn(8) == 0 {
		off = x.rnd.Intn(room)
	}
	if length == 0 {
		length = edges[x.rnd.Intn(len(edges))]
		switch x.rnd.Intn(8) {
		case 0:
			length = room // to the last byte
		case 1:
			length = 1 + x.rnd.Intn(room)
		}
	}
	length = min(length, room-off)
	b := x.r.Bytes
	mbuf.PrepareTx(b, at, x.m.VA, uint16(off), uint32(length))
	flags := x.rnd.Uint64() &^ uint64(mbuf.RxIPChecksumMask|mbuf.RxL4ChecksumMask|mbuf.Elsewhere)
	if x.rnd.Intn(4) > 0 {
		flags |= mbuf.RxIPChecksumGood
	} else if x.rnd.Intn(2) == 0 {
		flags |= mbuf.RxIPChecksumMask &^ mbuf.RxIPChecksumGood
	}
	if x.rnd.Intn(4) > 0 {
		flags |= mbuf.RxL4ChecksumGood
	}
	if flags&mbuf.RxIPChecksumMask == mbuf.RxIPChecksumGood {
		opts = packetio.OptL3ChecksumOK
		if flags&mbuf.RxL4ChecksumMask == mbuf.RxL4ChecksumGood {
			opts |= packetio.OptChecksumOK
		}
	}
	mbuf.SetOlFlags(b, at, flags)
	o := mbuf.Offsets()
	x.rnd.Read(b[at+o["pkt_len"]-4:][:8]) // packet_type and pkt_len
	data = b[at+x.l.MbufSize+off:][:length]
	x.rnd.Read(data)
	return bytes.Clone(data), opts
}

// arrive has the hardware receive one of kind k, if the driver has the buffers.
func (x *intoRig) arrive(k kind, length int) bool {
	b := x.r.Bytes
	need := 1
	if k == chained {
		need = 2 + x.rnd.Intn(3)
	} else if k >= chainShort && k <= chainForeign {
		need = 3
	} else if k == foreign || k == sibling {
		need = 0
	}
	if len(x.held) < need {
		return false
	}
	a := arrival{kind: k}
	for range need {
		a.segs = append(a.segs, x.pop())
	}
	if need > 0 {
		a.va = a.segs[0]
		a.data, a.opts = x.write(a.va, length)
	}
	at := func(i int) int { return int(a.segs[i] - x.r.VA) }
	if need > 1 {
		for i := range a.segs[1:] {
			mbuf.SetNext(b, at(i), a.segs[i+1])
		}
		mbuf.SetNbSegs(b, at(0), uint16(need))
	}
	switch k {
	case badLength:
		off, dataLen, room := 0, 0, x.l.BufferLen()
		switch x.rnd.Intn(5) {
		case 0:
			off = x.rnd.Intn(room)
		case 1:
			off = x.rnd.Intn(room)
			dataLen = room - off + 1
		case 2:
			off, dataLen = x.rnd.Intn(room), 0xffff
		case 3:
			off, dataLen = room, 1
		case 4: // in the next frame's buffer
			off, dataLen = x.l.Stride+x.rnd.Intn(room), 1
		}
		mbuf.PrepareTx(b, at(0), x.m.VA, uint16(off), uint32(dataLen))
	case noSegments:
		mbuf.SetNbSegs(b, at(0), 0)
	case chainShort: // says two, and there is a third
		mbuf.SetNbSegs(b, at(0), 2)
	case chainLong:
		mbuf.SetNbSegs(b, at(0), 4)
	case chainForeign:
		mbuf.SetNext(b, at(1), x.elsewhere())
	case foreign:
		a.va = x.elsewhere()
	case sibling: // a good packet in it
		f := x.rnd.Intn(intoFirst)
		if x.rnd.Intn(2) == 0 {
			f += intoFirst + intoFrames
		}
		a.va = x.mbufOf(f)
		x.write(a.va, 0)
	case interior:
		a.va += uint64(64 * (1 + x.rnd.Intn(2)))
		mbuf.PrepareTx(b, int(a.va-x.r.VA), x.m.VA, 100, 60) // and it looks like a good one
	}
	x.wait = append(x.wait, a)
	return true
}

func (x *intoRig) elsewhere() uint64 {
	switch x.rnd.Intn(3) {
	case 0:
		return x.r.VA - 1 - uint64(x.rnd.Intn(5000))
	case 1:
		return x.r.VA + uint64(len(x.r.Bytes)+x.rnd.Intn(5000))
	}
	return uint64(1 + x.rnd.Intn(5000)) // reading there is a crash
}

// entries describes n buffers of the caller, in any order and none touching
// another. With room 0 each has its own size.
func (x *intoRig) entries(n, room int) []packetio.Desc {
	into := make([]packetio.Desc, n)
	for i, s := range x.rnd.Perm(intoDepth)[:n] {
		r := room
		if r == 0 {
			r = x.l.BufferLen()
			if x.rnd.Intn(3) == 0 {
				r = edges[x.rnd.Intn(len(edges))]
			}
		}
		at := x.rnd.Intn(intoSlot - r + 1)
		if x.rnd.Intn(4) == 0 {
			at = intoSlot - r // of the last one, to the end of the memory
		}
		into[i] = packetio.Desc{Addr: uint64(s*intoSlot + at), Len: uint32(r), Options: x.rnd.Uint32()}
	}
	return into
}

// receive makes one call and compares everything with what has to come of it.
// The driver returns no more than burst packets at a time.
func (x *intoRig) receive(into []packetio.Desc, burst int) (n, tooLong int, err error) {
	t := x.t
	t.Helper()
	vas := make([]uint64, len(x.wait))
	for i, a := range x.wait {
		vas[i] = a.va
	}
	fakeport.Give(vas)
	fakeport.BurstMax(burst)

	// How far the call may go.
	look := 0
	most := min(len(into), intoDepth)
	if most >= 8 { // the driver is asked for a multiple of eight
		most -= most % 8
	}
	for look < most {
		want := min(32, most-look)
		k := min(want, burst, len(x.wait)-look)
		if look += k; k < want {
			break
		}
	}
	before := slices.Clone(into)
	wantInto := slices.Clone(into)
	x.rnd.Read(x.mem)
	wantMem := bytes.Clone(x.mem)
	wantN, wantLong, wantBytes, failed, toGo := 0, 0, uint64(0), false, !x.inC
	for _, a := range x.wait[:look] {
		x.seen[a.kind]++
		toGo = toGo || a.kind != good
		if toGo {
			x.toGo++
		}
		switch a.kind {
		case good:
			wantBytes += uint64(len(a.data))
			if to := &wantInto[wantN]; len(a.data) > int(to.Len) {
				wantLong++
			} else {
				copy(wantMem[to.Addr:], a.data)
				to.Len, to.Options = uint32(len(a.data)), a.opts
				wantN++
			}
		case chained:
			x.chained++
		case badLength:
			x.badLen++
		default:
			failed = true
			x.lost = append(x.lost, a.segs...)
			if a.kind < foreign {
				x.chained++ // counted before anyone looks at the rest of it
			}
			if a.kind >= chainForeign {
				x.foreign++
			}
		}
	}
	if wantN+wantLong > 0 {
		x.batches++
	}
	if wantN > 0 && failed {
		x.mixed++
	}
	if len(x.wait) > look && look == most && look > 0 {
		x.bounded++
	}
	x.long += wantLong
	x.packets += uint64(wantN + wantLong)
	x.tooLong += uint64(wantLong)
	x.bytes += wantBytes

	n, tooLong, err = x.q.ReceiveInto(x.mem, into)
	if took := len(vas) - fakeport.Left(); took != look {
		t.Fatalf("the call with %d entries took %d of %d packets; want %d", len(into), took, len(vas), look)
	}
	if n != wantN || tooLong != wantLong || (err != nil) != failed || err != nil && !errors.Is(err, packetio.ErrQueueFailed) {
		t.Fatalf("%d packets, %d too long, %v; want %d, %d, failed %v\nfrom %v", n, tooLong, err, wantN, wantLong, failed, x.wait[:look])
	}
	if !slices.Equal(into, wantInto) {
		t.Fatalf("the entries are\n%v\nwant\n%v\nthey were\n%v", into, wantInto, before)
	}
	if !bytes.Equal(x.mem, wantMem) {
		t.Fatalf("the caller's memory is not what it should be")
	}
	x.wait = x.wait[look:]
	x.look(failed)
	return n, tooLong, err
}

// look compares the counters and finds every frame.
func (x *intoRig) look(failed bool) {
	t, s := x.t, &x.q.Stats
	t.Helper()
	left := x.toGo // nobody left anything to Go in Go
	if x.c != nil {
		left = x.c.left
	}
	if _, at := x.m.Supply.Raw(); s.Filled.Load() != uint64(at.Tail-x.tail) {
		t.Fatalf("%d counted as filled, and %d were", s.Filled.Load(), at.Tail-x.tail)
	}
	got := []uint64{s.Packets.Load(), s.Bytes.Load(), s.Batches.Load(), s.Chained.Load(), s.BadLen.Load(), s.Foreign.Load(), s.TooLong.Load(), left}
	want := []uint64{x.packets, x.bytes, x.batches, x.chained, x.badLen, x.foreign, x.tooLong, x.toGo}
	if !slices.Equal(got, want) {
		t.Fatalf("packets, bytes, batches, chained, bad length, foreign, too long, left to Go:\n%v; want\n%v", got, want)
	}
	if x.q.PoolRejected() != 0 {
		t.Fatalf("the free list refused %d", x.q.PoolRejected())
	}
	if !failed && (x.q.NumFreeFrames() != 0 || x.m.Returned.Len() != 0) {
		t.Fatalf("%d frames are free and %d returned, and the driver was not given them", x.q.NumFreeFrames(), x.m.Returned.Len())
	}
	all := x.supplied()
	theirs := len(all)
	all = append(all, inRing(x.m.Returned)...) // the driver's as far as the queue knows
	all = append(all, x.held...)
	for _, a := range x.wait {
		all = append(all, a.segs...)
	}
	all = append(all, x.lost...)
	if n := len(all); x.q.NumOutstanding() != n {
		t.Fatalf("%d outstanding, and the driver has %d", x.q.NumOutstanding(), n)
	}
	if n := len(all) + x.q.NumFreeFrames(); n != intoFrames {
		t.Fatalf("%d frames: %d supplied, %d held, %d free, %d lost; want %d", n, theirs, len(x.held), x.q.NumFreeFrames(), len(x.lost), intoFrames)
	}
	slices.Sort(all)
	for i, va := range all {
		if i > 0 && va == all[i-1] {
			t.Fatalf("the frame at %#x is in two places", va)
		}
		if f := (int(va-x.r.VA) - x.l.ObjHeader) / x.l.Stride; f < intoFirst || f >= intoFirst+intoFrames || va != x.mbufOf(f) {
			t.Fatalf("%#x is not the mbuf of a frame of this queue", va)
		}
	}
}

// Everything at random: what arrives, how the driver delivers it, which buffers
// the caller has, and frames that the driver gives back unused.
func TestReceiveIntoLeavesToGo(t *testing.T) {
	eachWay(t, func(t *testing.T, x *intoRig) {
		for round := 0; round < 1500; round++ {
			x.open()
			bad := []int{0, 10, 30, 100}[x.rnd.Intn(4)] // percent of the packets
			end := x.rnd.Intn(3) == 0                   // with a frame lost
			for step := 0; step < 12; step++ {
				x.take(x.rnd.Intn(80))
				for range x.rnd.Intn(90) {
					k := good
					if x.rnd.Intn(100) < bad {
						k = chained + kind(x.rnd.Intn(2))
					}
					if end && step > 1 && x.rnd.Intn(30) == 0 {
						k = noSegments + kind(x.rnd.Intn(int(kinds-noSegments)))
					}
					x.arrive(k, 0)
				}
				if len(x.held) > 0 && x.rnd.Intn(5) == 0 {
					var back []uint64
					for range 1 + x.rnd.Intn(len(x.held)) {
						back = append(back, x.pop())
					}
					if !x.m.Give(back) {
						t.Fatal("the mempool did not take a buffer back")
					}
				}
				into := x.entries(x.rnd.Intn(intoDepth+1), 0)
				if len(into) == intoDepth || x.rnd.Intn(20) == 0 { // more than it takes in one call
					into = append(into, x.entries(intoDepth, 0)[:x.rnd.Intn(intoDepth)]...)
				}
				if len(into) == 0 { // looks at nothing, and does nothing
					if n, long, err := x.q.ReceiveInto(x.mem, into); n != 0 || long != 0 || err != nil {
						t.Fatalf("%d, %d, %v without an entry", n, long, err)
					}
					continue
				}
				if x.rnd.Intn(8) == 0 {
					x.badEntry(into)
					continue
				}
				if _, _, err := x.receive(into, []int{1, 4, 16, 32}[x.rnd.Intn(4)]); err != nil {
					x.dead()
					break
				}
			}
		}
		for k, n := range x.seen {
			if n < 40 {
				t.Errorf("only %d: %v", n, kind(k))
			}
		}
		if x.mixed < 40 || x.long < 1000 || x.invalid < 100 || x.unposted < 20 || x.bounded < 100 {
			t.Errorf("%d failures behind good packets, %d too long, %d bad entries, %d calls that left packets", x.mixed, x.long, x.invalid, x.bounded)
		}
		t.Logf("%v, %d failures behind good packets, %d too long, %d bad entries, %d calls that left packets", x.seen, x.mixed, x.long, x.invalid, x.bounded)
	})
}

// badEntry spoils one entry: nothing may be received.
func (x *intoRig) badEntry(into []packetio.Desc) {
	x.t.Helper()
	if x.rnd.Intn(3) == 0 { // one that this call would not get to
		into = append(into, x.entries(intoDepth, 0)...)
	}
	at := x.rnd.Intn(len(into))
	if x.rnd.Intn(3) == 0 {
		at = len(into) - 1
	}
	d, size := &into[at], uint64(len(x.mem))
	switch x.rnd.Intn(8) {
	case 0:
		d.Len = 0
	case 1:
		d.Addr = size
	case 2:
		d.Addr, d.Len = size-10, 11
	case 3:
		d.Addr = ^uint64(0) - uint64(d.Len) + 1 // ends at 0
	case 4:
		d.Len = ^uint32(0)
	case 5: // the end is past 2^63 by more than the memory is large
		d.Addr, d.Len = 1<<63-1, ^uint32(0)
	case 6:
		d.Addr = 1 << 63
	case 7:
		d.Addr = x.rnd.Uint64() | size
	}
	was, mem := slices.Clone(into), bytes.Clone(x.mem)
	vas := make([]uint64, len(x.wait))
	for i, a := range x.wait {
		vas[i] = a.va
	}
	fakeport.Give(vas)
	state := func() [6]int {
		s := &x.q.Stats
		return [6]int{x.m.Supply.Len(), x.m.Returned.Len(), x.q.NumFreeFrames(), x.q.NumOutstanding(), int(s.Filled.Load()), int(s.PoolEmpty.Load())}
	}
	before := state()
	if before[1] > 0 {
		x.unposted++
	}
	n, long, err := x.q.ReceiveInto(x.mem, into)
	if after := state(); after != before {
		x.t.Fatalf("supply, returned, free, outstanding, filled, empty were %d, and are %d after a bad entry", before, after)
	}
	if n != 0 || long != 0 || !errors.Is(err, packetio.ErrBadLength) {
		x.t.Fatalf("%d, %d, %v for a bad entry", n, long, err)
	}
	if fakeport.Left() != len(vas) || !slices.Equal(was, into) || !bytes.Equal(mem, x.mem) {
		x.t.Fatal("a call with a bad entry did something")
	}
	x.invalid++
	x.look(true) // frames may still wait to be given to the driver
}

// dead looks at a queue that has failed: no call touches the driver again.
func (x *intoRig) dead() {
	x.t.Helper()
	fakeport.Give([]uint64{x.mbufOf(intoFirst)})
	n, long, err := x.q.ReceiveInto(x.mem, x.entries(8, 0))
	if n != 0 || long != 0 || !errors.Is(err, packetio.ErrQueueFailed) || fakeport.Left() != 1 {
		x.t.Fatalf("a failed queue: %d, %d, %v, %d packets left of 1", n, long, err, fakeport.Left())
	}
	x.look(true)
}

// Each kind at each place of a full batch, alone among good packets.
func TestReceiveIntoEachPlace(t *testing.T) {
	eachWay(t, func(t *testing.T, x *intoRig) {
		for k := chained; k < kinds; k++ {
			for at := 0; at < intoDepth; at++ {
				x.open()
				x.take(intoFrames)
				for i := 0; i < intoDepth; i++ {
					if i == at {
						x.arrive(k, 0)
					} else {
						x.arrive(good, 60+i)
					}
				}
				n, _, err := x.receive(x.entries(intoDepth, 1800), 32)
				if n != intoDepth-1 || (err != nil) != k.fatal() {
					t.Fatalf("%v at %d: %d packets, %v", k, at, n, err)
				}
			}
		}
	})
}

// A stream of packets that are all too long, faster than anyone reads it.
func TestReceiveIntoTooLongForEver(t *testing.T) {
	eachWay(t, func(t *testing.T, x *intoRig) {
		for call := 0; call < 600; call++ {
			if call%100 == 0 {
				x.open()
			}
			x.take(intoFrames)
			for x.arrive(good, 1000) {
			}
			waiting := len(x.wait)
			entries := []int{1, 8, 32, 33, 64}[call%5]
			want := entries
			if entries == 33 {
				want = 32 // a driver is not asked for one more
			}
			n, long, err := x.receive(x.entries(entries, 100), 32)
			if n != 0 || long != want || err != nil || len(x.wait) != waiting-want {
				t.Fatalf("%d, %d, %v for %d entries, and %d of %d packets wait", n, long, err, entries, len(x.wait), waiting)
			}
		}
	})
}

// Packets that Receive took earlier come out of a stash, with every length.
func TestCopyOutOfAStash(t *testing.T) {
	eachWay(t, func(t *testing.T, x *intoRig) {
		if x.inC {
			t.Skip("there is no C in this")
		}
		long := 0
		for round := 0; round < 3000; round++ {
			x.open()
			x.take(1 + x.rnd.Intn(intoDepth))
			for x.arrive(good, 0) {
			}
			var stash []packetio.Desc
			for _, a := range x.wait {
				at := int(a.va - x.r.VA)
				stash = append(stash, packetio.Desc{Addr: uint64(at + x.l.MbufSize + int(mbuf.DataOff(x.r.Bytes, at))), Len: uint32(len(a.data)), Options: a.opts})
			}
			stash = stash[:1+x.rnd.Intn(len(stash))]
			into := x.entries(len(stash)+x.rnd.Intn(intoDepth-len(stash)+1), 0)
			was := slices.Clone(into)
			x.rnd.Read(x.mem)
			mem, want, n, over := bytes.Clone(x.mem), slices.Clone(into), 0, 0
			for _, a := range x.wait[:len(stash)] {
				if len(a.data) > int(want[n].Len) {
					over++
					continue
				}
				copy(mem[want[n].Addr:], a.data)
				want[n].Len, want[n].Options = uint32(len(a.data)), a.opts
				n++
			}
			gotN, gotLong := x.q.CopyOut(x.mem, into, stash)
			if gotN != n || gotLong != over || !slices.Equal(into, want) || !bytes.Equal(mem, x.mem) {
				t.Fatalf("%d, %d; want %d, %d\n%v\n%v\nfrom %v", gotN, gotLong, n, over, into, want, was)
			}
			long += over
			if x.q.Stats.TooLong.Load() != uint64(over) || x.q.Stats.Packets.Load() != 0 {
				t.Fatalf("%d counted as too long, %d packets; want %d and none", x.q.Stats.TooLong.Load(), x.q.Stats.Packets.Load(), over)
			}
			if x.q.NumFreeFrames() != 0 || x.m.Supply.Len() != intoFrames-len(x.wait)+len(stash) {
				t.Fatalf("%d free, %d supplied", x.q.NumFreeFrames(), x.m.Supply.Len())
			}
		}
		// Another queue's frame does not reach the program, and stops the queue.
		x.open()
		d := packetio.Desc{Addr: uint64((intoFirst-1)*x.l.Stride + 256), Len: 1}
		into := x.entries(1, 0)
		if n, _ := x.q.CopyOut(x.mem, into, []packetio.Desc{d}); n != 0 || !errors.Is(x.q.Dead(), packetio.ErrQueueFailed) || x.q.Stats.Foreign.Load() == 0 {
			t.Errorf("another queue's frame: %d packets, %v", n, x.q.Dead())
		}
		if long < 1000 {
			t.Errorf("only %d too long", long)
		}
	})
}

// virtio-user takes buffers and gives back what it held on another thread when it
// reconnects, while the queue refills the supply, in Go and in C.
func TestTheSupplyIsSharedWithAnotherThread(t *testing.T) {
	eachWay(t, func(t *testing.T, x *intoRig) {
		if !x.inC {
			return // both ways of the queue are used here, on C's rings
		}
		// The driver takes buffers as fast as they come, so that the supply is nearly empty
		// and an address is taken as soon as the index says that it is there.
		arrived, wrong, stop := make(chan []uint64, intoFrames), make(chan string, 1), make(chan bool)
		var drivers [intoFrames]atomic.Bool // from when it took a buffer to when it is put back
		frameOf := func(va uint64) int { return int(va-x.mbufOf(intoFirst)) / x.l.Stride }
		empty := 0
		go func() { // the driver, which has what it took until it gives it back
			defer close(arrived)
			runtime.LockOSThread()
			for turn := 0; ; turn++ {
				select {
				case <-stop:
					return
				default:
				}
				vas, ok := x.m.Take(1 + turn%9)
				if !ok {
					empty++
					runtime.Gosched()
					continue
				}
				for _, va := range vas {
					at := va - x.mbufOf(intoFirst)
					if at >= uint64(intoFrames*x.l.Stride) || at%uint64(x.l.Stride) != 0 || drivers[frameOf(va)].Swap(true) {
						wrong <- fmt.Sprintf("turn %d: took %#x, which it has or is no buffer", turn, va)
						return
					}
				}
				for _, va := range vas {
					mbuf.PrepareTx(x.r.Bytes, int(va-x.r.VA), x.m.VA, mbuf.Headroom, 60)
				}
				if turn%3 == 0 {
					for _, va := range vas {
						drivers[frameOf(va)].Store(false)
					}
					x.m.Give(vas) // unused
				} else {
					arrived <- vas
				}
			}
		}()
		halt := sync.OnceFunc(func() { close(stop) }) // the driver, which then closes arrived
		into := make([]packetio.Desc, intoDepth)
		packets, end := uint64(0), time.Now().Add(2*time.Second)
		for open := true; open; {
			vas, more := <-arrived
			fakeport.Give(vas)
			for i := range into {
				into[i] = packetio.Desc{Addr: uint64(i * intoSlot), Len: intoSlot}
			}
			for _, va := range vas {
				drivers[frameOf(va)].Store(false)
			}
			n, _, err := x.q.ReceiveInto(x.mem, into)
			if err != nil || n != len(vas) {
				t.Errorf("%d of %d, %v", n, len(vas), err)
				halt()
				for range arrived {
				}
				break
			}
			packets += uint64(n)
			if open = more; open && time.Now().After(end) {
				end = end.Add(time.Hour)
				halt()
			}
		}
		select {
		case w := <-wrong:
			t.Error(w)
		default:
		}
		if t.Failed() {
			return
		}
		fakeport.Give(nil)
		x.q.ReceiveInto(x.mem, into)
		if n := x.m.Supply.Len(); n != intoFrames || x.q.NumOutstanding() != intoFrames || x.q.NumFreeFrames() != 0 {
			t.Errorf("%d in the supply, %d the driver's and %d free, want all %d in the supply", n, x.q.NumOutstanding(), x.q.NumFreeFrames(), intoFrames)
		}
		if packets < 20000 || empty < 1000 {
			t.Errorf("only %d packets, and the supply was empty %d times", packets, empty)
		}
	})
}

// A driver that has one buffer gives two, and the first is one that the caller has: a
// receiver that puts back only as many as there is room for puts back that one. Another
// thread takes whatever comes into the supply, as a driver does, so it is not enough to find
// out afterwards. Nothing may be delivered either.
func TestNothingIsUsedOfAnImpossibleBatch(t *testing.T) {
	eachWay(t, func(t *testing.T, x *intoRig) {
		for _, kinds := range []string{"packets", "a chain", "a buffer came back meanwhile", "a count too large", "frees that do not fit"} {
			x.open()
			x.take(intoFrames)
			x.q.Fill(intoFrames)
			x.take(intoFrames)
			for _, va := range x.held {
				x.write(va, 60)
			}
			own := 1 // what the driver keeps
			switch kinds {
			case "a chain", "a buffer came back meanwhile":
				own = 2
			case "a count too large":
				own = 40
			}
			given := slices.Clone(x.held[own:])
			for len(given) > 0 {
				k := min(len(given), 32)
				fakeport.Give(given[:k])
				if got := x.q.Receive(32); len(got) != k {
					t.Fatalf("received %d of %d: %v", len(got), k, x.q.Dead())
				}
				given = given[k:]
			}
			callers, batch := x.held[own], []uint64{x.held[own], x.held[0]}
			x.write(callers, 60)
			var before func()
			switch kinds {
			case "a chain": // the last packet has the driver's two buffers
				a, b := int(x.held[0]-x.r.VA), int(x.held[1]-x.r.VA)
				mbuf.SetNbSegs(x.r.Bytes, a, 2)
				mbuf.SetNext(x.r.Bytes, a, x.held[1])
				mbuf.SetNext(x.r.Bytes, b, 0)
			case "a buffer came back meanwhile":
				before = func() { x.m.Give(x.held[1:2]) }
			case "frees that do not fit": // and then a batch that is possible is not, either
				batch = batch[1:]
				_, at := x.m.Returned.Raw()
				before = func() { at.Lost = 1 }
				defer func() { at.Lost = 0 }()
			case "a count too large": // after 32 packets that are good
				batch = x.held[:32]
				fakeport.Lie(true)
			}
			fakeDriverBefore = before
			if x.inC {
				x.c.before, fakeDriverBefore = before, nil
			}
			if x.q.NumOutstanding() != own || x.m.Supply.Len() != 0 || x.q.NumFreeFrames() != 0 {
				t.Fatalf("%d out, %d in the supply", x.q.NumOutstanding(), x.m.Supply.Len())
			}

			stop, taken := make(chan bool), make(chan uint64, 1)
			go func() {
				defer close(taken)
				for {
					if vas, ok := x.m.Take(1); ok {
						taken <- vas[0]
						return
					}
					select {
					case <-stop:
						return
					default:
					}
				}
			}()
			fakeport.Give(batch)
			into := x.entries(40, 256)
			clear(x.mem)
			was := slices.Clone(into)
			n, tooLong, err := x.q.ReceiveInto(x.mem, into)
			fakeDriverBefore = nil
			fakeport.Lie(false)
			time.Sleep(time.Millisecond)
			close(stop)
			for va := range taken {
				t.Errorf("%s: the driver got the buffer at %#x, and the caller has %#x", kinds, va, callers)
			}
			if n != 0 || tooLong != 0 || !errors.Is(err, packetio.ErrQueueFailed) || x.q.Failures() != 1 {
				t.Errorf("%s: %d and %d packets, %v", kinds, n, tooLong, err)
			}
			if x.m.Supply.Len() != 0 || x.q.NumFreeFrames() != 0 || x.q.NumOutstanding() != own {
				t.Errorf("%s: %d in the supply, %d free, %d out", kinds, x.m.Supply.Len(), x.q.NumFreeFrames(), x.q.NumOutstanding())
			}
			// C sees the chain only when it has copied what is before it.
			if chain := x.inC && kinds == "a chain"; !chain && !slices.Equal(into, was) || !chain && slices.ContainsFunc(x.mem, func(b byte) bool { return b != 0 }) {
				t.Errorf("%s: something was copied", kinds)
			}
		}
	})
}
