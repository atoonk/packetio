//go:build linux && cgo && dpdk && (amd64 || arm64)

package queue

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk/internal/burst"
	"github.com/atoonk/packetio/dpdk/internal/burst/fakeport"
	"github.com/atoonk/packetio/dpdk/internal/count"
	"github.com/atoonk/packetio/dpdk/internal/mbuf"
)

// The same calls through C and through SendFunc in Go must give the same answers and
// counters, and the driver the same packets. The frames may be others: C has taken some
// for the entries behind a bad one. TestMixedUseKeepsEveryFrame looks after those.
func TestTransmitFromInCMatchesGo(t *testing.T) {
	const frames, depth = 64, 48
	rnd := rand.New(rand.NewSource(1))
	mem := make([]byte, 5000)
	rnd.Read(mem)
	most := newRig(t, 1).l.MaxPacket()
	seen := map[string]int{}
	copiedInC, reusedInC = 0, 0
	for round := range rounds(3000) {
		rigs := []*rig{newRigSeeded(t, newRig, frames, int64(round)), newRigSeeded(t, newRigC, frames, int64(round))}
		var qs []*Tx
		for _, r := range rigs {
			r.pmd.watch = true
			qs = append(qs, r.tx(t, poolB, 0, frames, depth))
		}
		for step := range 12 {
			from := make([]packetio.Desc, []int{0, 1, 2, 7, 31, 32, 33, 60, 100}[rnd.Intn(9)])
			for i := range from {
				n := []int{1 + rnd.Intn(200), 1 + rnd.Intn(most), most}[rnd.Intn(3)]
				from[i] = packetio.Desc{Addr: uint64(rnd.Intn(len(mem) - n + 1)), Len: uint32(n), Options: rnd.Uint32() &^ packetio.OptContinued}
			}
			bad := len(from)
			for k := rnd.Intn(3); k > 0 && len(from) > 0; k-- {
				i := rnd.Intn(len(from))
				bad = min(bad, i)
				from[i] = wrong(len(mem), most)[rnd.Intn(len(wrong(len(mem), most)))]
			}
			accept, refuse, thresh := rnd.Intn(40), rnd.Intn(10) == 0, []int{0, 1, 8, 32}[rnd.Intn(4)]
			if round%4 == 0 {
				thresh = 1000 // the driver keeps all, until no frame is free
			}
			var got [2]string
			for i, q := range qs {
				r := rigs[i]
				r.pmd.accept, r.pmd.refuse, r.pmd.compThresh = accept, refuse, thresh
				n, err := q.TransmitFrom(mem, from)
				switch {
				case err != nil:
					seen["an error"]++
				case n > 0 && n < min(bad, depth):
					seen["a short send"]++
				case n == depth:
					seen["a full batch"]++
				}
				if err != nil && n == 0 && refuse && len(from) > 0 {
					seen["a bad entry on a full ring"]++
				}
				s := &q.Stats
				got[i] = fmt.Sprintln(n, err, len(r.pmd.holding), packets(r.pmd.sentBytes), q.NumInFlight(), q.pool.Len(), s.Packets.Load(), s.Bytes.Load(), s.Batches.Load(),
					s.Completed.Load(), s.RingFull.Load(), s.PoolEmpty.Load(), s.Pokes.Load(), q.PoolRejected(), q.probe, q.wait, q.pause, q.Dead(), r.pmd.fault)
			}
			if got[0] != got[1] {
				t.Fatalf("round %d, step %d:\nGo %sC  %s", round, step, got[0], got[1])
			}
		}
	}
	if reusedInC < rounds(100000) {
		t.Errorf("only %d frames were used again", reusedInC)
	}
	for _, what := range []string{"an error", "a short send", "a full batch", "a bad entry on a full ring"} {
		if seen[what] < rounds(100) || copiedInC < rounds(10000) {
			t.Errorf("%d batches in C, and only %d with %s", copiedInC, seen[what], what)
		}
	}
}

// wrong is every kind of entry that cannot be sent from size bytes of memory in
// frames that carry most.
func wrong(size, most int) []packetio.Desc {
	m := uint64(size)
	return []packetio.Desc{
		{Addr: 0, Len: 0}, {Addr: m, Len: 0}, {Addr: m, Len: 1}, {Addr: m - 1, Len: 2}, {Addr: m - 60, Len: 61},
		{Addr: 0, Len: uint32(most) + 1}, {Addr: 0, Len: 1<<32 - 1}, {Addr: 60, Len: 1<<32 - 60},
		{Addr: 1<<64 - 1, Len: 2}, {Addr: 1<<64 - 1, Len: 1}, {Addr: 1<<64 - 60, Len: 120}, {Addr: 1 << 63, Len: 60},
		{Addr: 1<<63 - 1, Len: 1<<32 - 1}, {Addr: 1<<63 - 1, Len: 60}, {Addr: 1<<63 - 1, Len: uint32(most)}, {Addr: m + 1, Len: 1}, {Addr: m + 1<<32, Len: 60},
		{Addr: 0, Len: 60, Options: packetio.OptContinued}, {Addr: 0, Len: 60, Options: 1<<32 - 1},
	}
}

// Every wrong entry at every place, with every number taken before it.
func TestTransmitFromStopsAtABadEntry(t *testing.T) {
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		for _, size := range []int{60, 4000} { // less than a frame, and more
			stopsAtABadEntry(t, build, make([]byte, size))
		}
	})
}

func stopsAtABadEntry(t *testing.T, build func(testing.TB, int) *rig, mem []byte) {
	const batch = 9
	r := build(t, 32)
	q := r.tx(t, poolA, 0, 32, 16)
	most := r.l.MaxPacket()
	for k, d := range wrong(len(mem), most) {
		for at := range batch {
			for take := 0; take <= batch; take++ {
				from := some(batch)
				from[at] = d
				r.pmd.accept, r.pmd.refuse = take, take == 0
				n, err := q.TransmitFrom(mem, from)
				why := packetio.ErrBadLength
				if d.Options != 0 {
					why = packetio.ErrUnsupported
				}
				if n != min(at, take) || (n == at) != errors.Is(err, why) || (n == at) != (err != nil) {
					t.Fatalf("kind %d at %d, %d taken: %d, %v", k, at, take, n, err)
				}
				r.pmd.release()
				if q.Complete(32); q.NumFreeFrames() != 32 || q.NumInFlight() != 0 || q.PoolRejected() != 0 || r.pmd.fault != nil {
					t.Fatalf("kind %d at %d, %d taken: %d frames free, %v", k, at, take, q.NumFreeFrames(), r.pmd.fault)
				}
			}
		}
	}
	// There is no memory at all. Every frame is still there, and once: those from the
	// free list and those the driver has just freed.
	for _, back := range []int{0, 2, 5} {
		r.pmd.accept, r.pmd.refuse = 0, false
		q.TransmitFrom(mem, some(back))
		r.pmd.release()
		if n, err := q.TransmitFrom(nil, some(3)); n != 0 || !errors.Is(err, packetio.ErrBadLength) {
			t.Errorf("no memory: %d, %v", n, err)
		}
		frames := q.pool.Pop(32, nil)
		slices.Sort(frames)
		if len(slices.Compact(slices.Clone(frames))) != 32 {
			t.Errorf("no memory, %d frames to use again: %d are free, and they are %v", back, len(frames), frames)
		}
		for _, f := range frames {
			q.pool.Push(f)
		}
	}
	// The room for a batch ends just before the bad entry.
	q = r.tx(t, poolA, 0, 4, 16)
	from := some(5)
	from[4].Len = 0
	r.pmd.accept, r.pmd.refuse = 0, false
	if n, err := q.TransmitFrom(mem, from); n != 4 || !errors.Is(err, packetio.ErrBadLength) {
		t.Errorf("4 frames, and the fifth entry is bad: %d, %v", n, err)
	}
}

// The mbuf is byte for byte what Transmit writes, and nothing beside it and the
// packet changes. With a driver that lies nothing is counted.
func TestCopyFramesWritesWhatPrepareTxDoes(t *testing.T) {
	const n = 8
	a, b := newRigSeeded(t, newRigC, n, 1), newRigSeeded(t, newRigC, n, 1)
	c := burst.NewTx(fakeport.Port(), 0, a.regionVA, len(a.region), a.l, poolA)
	fakeport.Accept(1 << 16)
	mem := make([]byte, 5000)
	rand.New(rand.NewSource(2)).Read(mem)
	var starts []uint64
	var from []packetio.Desc
	bytesOf := 0
	for f := range n {
		m, ln := a.l.MbufOffset(f*a.l.Stride), 1+f*f*30
		starts = append(starts, uint64(f*a.l.Stride))
		from = append(from, packetio.Desc{Addr: uint64(3000 - ln), Len: uint32(ln)})
		mbuf.PrepareTx(b.region, m, poolA, uint16(b.l.Headroom), uint32(ln))
		copy(b.region[m:m+16], a.region[m:]) // where the region is
		copy(b.region[f*a.l.Stride+a.l.DataStart():], mem[3000-ln:3000])
		bytesOf += ln
	}
	var s TxStats
	s.InFlight.Store(5)
	if valid, sent, fault, _ := c.CopyFrames(mem, from, 0, starts, make([]uint64, n), &s.Tx); valid != n || sent != n || fault != 0 {
		t.Fatalf("%d good, %d sent", valid, sent)
	}
	if !bytes.Equal(a.region, b.region) {
		t.Error("the frames differ")
	}
	if s.Packets.Load() != n || s.Bytes.Load() != uint64(bytesOf) || s.Batches.Load() != 1 || s.Completed.Load() != 0 || s.InFlight.Load() != 5+n {
		t.Errorf("counted %+v", &s.Tx)
	}
	fakeport.Lie(true)
	defer fakeport.Lie(false)
	if valid, sent, fault, _ := c.CopyFrames(mem, from, 0, starts, make([]uint64, n), &s.Tx); valid != n || sent != 0 || fault != count.TooMany || s.Packets.Load() != n || s.InFlight.Load() != 5+n {
		t.Errorf("believed a driver that took more than it was given: %d, %d", valid, sent)
	}
}

// A queue that has failed or is closed sends nothing, from inside a callback too, and
// what a queue fails with after some packets went is returned with them.
func TestTransmitFromOnABrokenQueue(t *testing.T) {
	mem := make([]byte, 60)
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		for _, inside := range []bool{false, true} {
			r := build(t, 32)
			q := r.tx(t, poolA, 0, 32, 16)
			call := func() (n int, err error) { return q.TransmitFrom(mem, some(4)) }
			failed := call
			if inside {
				plain := call
				call = func() (n int, err error) {
					q.SendFunc(2, func(i int, _ []byte) int {
						if i == 1 {
							n, err = plain()
						}
						return 60
					})
					return n, err
				}
				// The queue has to fail in the callback: before, SendFunc would not call it.
				failed = func() (n int, err error) {
					q := r.tx(t, poolA, 0, 32, 16)
					q.SendFunc(1, func(int, []byte) int {
						q.fail(errors.New("x"))
						for range 2 {
							if n, err = q.TransmitFrom(mem, some(4)); n != 0 || err == nil || err != q.Dead() {
								t.Errorf("failed in a callback: %d, %v; the queue says %v", n, err, q.Dead())
							}
						}
						return 60
					})
					return n, err
				}
			}
			offered := func() int { return r.pmd.sent }
			q.fail(errors.New("x"))
			for range 2 {
				if n, err := q.TransmitFrom(mem, some(4)); n != 0 || err == nil || err != q.Dead() || offered() != 0 {
					t.Errorf("failed: %d, %v; the queue says %v", n, err, q.Dead())
				}
			}
			if n, err := failed(); n != 0 || !errors.Is(err, packetio.ErrQueueFailed) || offered() != 0 {
				t.Errorf("failed: %d, %v", n, err)
			}
			q = r.tx(t, poolA, 0, 32, 16)
			if n, err := call(); n != 4 || err != nil {
				t.Errorf("sound: %d, %v", n, err)
			}
			before := offered()
			q.SendFunc(2, func(i int, _ []byte) int {
				q.Close()
				if n, err := q.TransmitFrom(nil, some(4)); n != 0 || !errors.Is(err, packetio.ErrClosed) {
					t.Errorf("closed in a callback: %d, %v", n, err)
				}
				return 60
			})
			if n, err := q.TransmitFrom(nil, some(4)); n != 0 || !errors.Is(err, packetio.ErrClosed) || offered() != before {
				t.Errorf("closed: %d, %v", n, err)
			}
		}
		// The frame that comes back is foreign: the queue fails, and what went went.
		r := build(t, 32)
		q := r.tx(t, poolA, 0, 32, 16)
		q.TransmitFrom(mem, some(4))
		q.cfg.Returned.PushOne(1)
		n, err := q.TransmitFrom(mem, some(4))
		if n != 0 || !errors.Is(err, packetio.ErrQueueFailed) || err != q.Dead() {
			t.Errorf("a foreign frame came back: %d, %v; the queue says %v", n, err, q.Dead())
		}
	})
}

// A device that computes checksums is asked to, as by SendFunc.
func TestTransmitFromAsksForChecksums(t *testing.T) {
	const both = mbuf.TxIPv4 | mbuf.TxIPChecksum
	for _, offload := range []bool{true, false} {
		for proto, want := range map[byte]uint64{17: both | mbuf.TxUDPChecksum, 6: both | mbuf.TxTCPChecksum, 50: 0} {
			pkt := make([]byte, 60)
			pkt[12], pkt[14], pkt[17], pkt[23] = 8, 0x45, 46, proto
			const lengths = uint64(14 | 20<<7)
			if !offload {
				want = 0
			}
			var frames [2][]byte
			for i, how := range []string{"TransmitFrom", "SendFunc"} {
				r := newRigC(t, 16)
				q := r.txOffload(t, poolA, 0, 16, 16, offload, false)
				var n int
				if i == 0 {
					n, _ = q.TransmitFrom(pkt, some(1))
				} else {
					n, _ = q.SendFunc(1, func(_ int, b []byte) int { return copy(b, pkt) })
				}
				if n != 1 {
					t.Fatalf("%s: %d sent", how, n)
				}
				m := int(r.pmd.holding[0] - r.regionVA)
				frames[i] = bytes.Clone(r.region[m+mbuf.Size+mbuf.Headroom:][:60])
				if f := mbuf.OlFlags(r.region, m); f != want {
					t.Errorf("%s of protocol %d, offload %v: flags %#x, want %#x", how, proto, offload, f, want)
				}
				if l := mbuf.TxOffload(r.region, m); want != 0 && l != lengths {
					t.Errorf("%s of protocol %d: header lengths %#x, want %#x", how, proto, l, lengths)
				}
			}
			if !bytes.Equal(frames[0], frames[1]) || !offload && !bytes.Equal(frames[0], pkt) {
				t.Errorf("protocol %d, offload %v: sent\n% x, and with SendFunc\n% x", proto, offload, frames[0], frames[1])
			}
		}
	}
}

// A UDP or TCP checksum covers the whole packet, so the NIC cannot compute it for a fragment,
// and in a later one would write it into the data. The one of the IPv4 header it can.
func TestFragmentsGetNoTransportChecksum(t *testing.T) {
	const header = mbuf.TxIPv4 | mbuf.TxIPChecksum
	for _, c := range []struct {
		name  string
		field uint16
		frag  bool
	}{
		{"whole", 0, false}, {"whole, do not fragment", 0x4000, false},
		{"first", 0x2000, true}, {"middle", 0x2001, true}, {"last", 0x1000, true}, {"last, small offset", 1, true},
	} {
		for proto, transport := range map[byte]uint64{17: mbuf.TxUDPChecksum, 6: mbuf.TxTCPChecksum} {
			at := map[byte]uint16{17: 6, 6: 16}[proto] // of the checksum in the header
			pkt := make([]byte, 60)
			pkt[12], pkt[14], pkt[17], pkt[23] = 8, 0x45, 46, proto
			pkt[20], pkt[21] = byte(c.field>>8), byte(c.field)
			want := uint64(header)
			if !c.frag {
				want |= transport
			}
			for how, send := range map[string]func(*rig, *Tx) (int, error){
				"TransmitFrom": func(_ *rig, q *Tx) (int, error) { return q.TransmitFrom(pkt, some(1)) },
				"SendFunc": func(_ *rig, q *Tx) (int, error) {
					return q.SendFunc(1, func(_ int, b []byte) int { return copy(b, pkt) })
				},
				"Transmit": func(r *rig, q *Tx) (int, error) {
					ds := lens(q.Alloc(1))
					copy(r.region[ds[0].Addr:], pkt)
					return q.Transmit(ds), nil
				},
			} {
				r := newRigC(t, 16)
				q := r.txOffload(t, poolA, 0, 16, 16, true, false)
				if n, err := send(r, q); n != 1 || err != nil {
					t.Fatalf("%s: %d sent, %v", how, n, err)
				}
				m := int(r.pmd.holding[0] - r.regionVA)
				if f := mbuf.OlFlags(r.region, m); f != want {
					t.Errorf("%s, protocol %d, %s: flags %#x, want %#x", c.name, proto, how, f, want)
				}
				if l := mbuf.TxOffload(r.region, m); l != 14|20<<7 {
					t.Errorf("%s, protocol %d, %s: header lengths %#x", c.name, proto, how, l)
				}
			}
			// Whoever asks for the checksum of a fragment is told.
			r := newRigC(t, 16)
			q := r.txOffload(t, poolA, 0, 16, 16, true, false)
			ds := lens(q.Alloc(1))
			copy(r.region[ds[0].Addr:], pkt)
			n, err := q.TransmitOffload(ds, []packetio.Offload{{Flags: packetio.OffloadNeedsCsum, CsumStart: 34, CsumOff: at}})
			if c.frag != errors.Is(err, packetio.ErrBadLength) || c.frag != (n == 0) {
				t.Errorf("%s, protocol %d, TransmitOffload: %d, %v", c.name, proto, n, err)
			}
		}
	}
}

// Inside the callback of SendFunc the arrays of the queue are in use, and TransmitFrom has
// others. It makes them once, so the same calls allocate no more there than one after the
// other. The pretend driver allocates in both, about as much.
func TestTransmitFromInsideSendFuncKeepsItsArrays(t *testing.T) {
	var allocs [2]float64
	for i, inside := range []bool{false, true} {
		r := newRigC(t, 64)
		q := r.tx(t, poolA, 0, 64, 64)
		mem, from := make([]byte, 60), some(4)
		send := func(int, []byte) int {
			if n, err := q.TransmitFrom(mem, from); n != 4 || err != nil {
				t.Fatal(n, err)
			}
			return 60
		}
		turn := func() {
			r.pmd.finish(64)
			build := send
			if !inside {
				for k := range 3 {
					send(k, nil)
				}
				build = func(int, []byte) int { return 60 }
			}
			if n, err := q.SendFunc(3, build); n != 3 || err != nil {
				t.Fatal(n, err)
			}
		}
		turn()
		allocs[i] = testing.AllocsPerRun(200, turn)
	}
	if allocs[1] > allocs[0]+1 { // its slices grow now and then
		t.Errorf("%.0f allocations, and %.0f inside SendFunc", allocs[0], allocs[1])
	}
}

// Before anything of a batch is touched: Reuse says where the freed frames are.
func TestCopyFramesWithoutReuse(t *testing.T) {
	r := newRigC(t, 4)
	c := burst.NewTx(fakeport.Port(), 0, r.regionVA, len(r.region), r.l, poolA)
	var s TxStats
	if valid, sent, _, ok := c.CopyFrames(make([]byte, 60), some(2), 1, []uint64{0}, make([]uint64, 2), &s.Tx); ok || valid != 0 || sent != 0 {
		t.Errorf("%d, %d, %v; want it refused", valid, sent, ok)
	}
}

// The driver frees what this queue did not send, at every place among what it did. That
// is not sent, and what follows is what follows without C.
func TestTransmitFromFindsAForeignFrame(t *testing.T) {
	const own, back = 32, 8
	mem := make([]byte, 60)
	for kind := range 5 {
		for at := range back {
			for batch := 1; batch <= back+2; batch++ {
				var got [2]string
				for i, build := range []func(testing.TB, int) *rig{newRig, newRigC} {
					r := build(t, 2*own)
					q := r.tx(t, poolA, own, own, 16)
					q.TransmitFrom(mem, some(back))
					stride := uint64(r.l.Stride)
					va := r.pmd.holding[at]
					switch kind {
					case 0:
						va = 1 // outside the region
					case 1:
						va = r.regionVA + uint64(len(r.region)) + 64
					case 2:
						va -= own * stride // another queue's
					case 3:
						va += 32 // inside one of ours, and no frame starts at such an address
					case 4:
						va = r.regionVA + own*stride - stride + 64 // the last one before ours
					}
					for j, v := range r.pmd.holding {
						if j == at {
							v = va
						}
						q.cfg.Returned.PushOne(v)
					}
					r.pmd.holding = nil
					n, err := q.TransmitFrom(mem, some(batch))
					for _, v := range r.pmd.holding {
						if off := v - r.regionVA; off < own*stride || off%stride != 64 {
							t.Fatalf("kind %d at %d, batch of %d: sent the mbuf at %#x", kind, at, batch, off)
						}
					}
					s := &q.Stats
					// How many came back before the bad one was seen may differ.
					if q.NumInFlight()+int(s.Completed.Load()) != back || q.NumInFlight()+q.NumFreeFrames() != own || q.NumInFlight() < back-at {
						t.Fatalf("kind %d at %d, batch of %d: %d in flight, %d completed, %d free", kind, at, batch,
							q.NumInFlight(), s.Completed.Load(), q.NumFreeFrames())
					}
					got[i] = fmt.Sprintln(n, err != nil, errors.Is(q.Dead(), packetio.ErrQueueFailed), q.NumHeld(),
						q.PoolRejected(), s.Foreign.Load(), s.Packets.Load(), len(r.pmd.holding))
				}
				if got[0] != got[1] {
					t.Fatalf("kind %d at %d, batch of %d:\nGo %sC  %s", kind, at, batch, got[0], got[1])
				}
			}
		}
	}
}

// An address the driver frees is the mbuf of a frame or the queue is at an end. Rounded
// down to a frame, or taken as it is, it would give that frame two owners. Those that
// came back with it stay where they are.
func TestOnlyMbufsComeBack(t *testing.T) {
	const own, back = 32, 8
	mem := make([]byte, 60)
	after := map[string]func(q *Tx){
		"Complete":                func(q *Tx) { q.Complete(back) },
		"Reclaim":                 func(q *Tx) { q.Reclaim(back, nil) },
		"SendFunc":                func(q *Tx) { q.SendFunc(1, func(_ int, b []byte) int { return 60 }) },
		"TransmitFrom":            func(q *Tx) { q.TransmitFrom(mem, some(back)) },
		"TransmitFrom with fewer": func(q *Tx) { q.TransmitFrom(mem, some(3)) },
	}
	for name, build := range map[string]func(testing.TB, int) *rig{"Go": newRig, "C": newRigC} {
		for what, next := range after {
			t.Run(name+", "+what, func(t *testing.T) {
				for at := range back {
					for _, kind := range []string{"8", "64", "128", "last line", "last line of the last", "64 in another queue's"} {
						r := build(t, 2*own)
						q := r.tx(t, poolA, own, own, 16)
						if n, err := q.TransmitFrom(mem, some(back)); n != back || err != nil {
							t.Fatal(n, err)
						}
						stride := uint64(r.l.Stride)
						va := r.pmd.holding[at]
						switch kind {
						case "8":
							va += 8
						case "64":
							va += 64
						case "128":
							va += 128
						case "last line":
							va += stride - 64 - uint64(r.l.ObjHeader)
						case "last line of the last":
							va = r.regionVA + 2*own*stride - 64
						case "64 in another queue's":
							va += 64 - own*stride
						}
						for j, v := range r.pmd.holding {
							if j == at {
								v = va
							}
							q.cfg.Returned.PushOne(v)
						}
						r.pmd.holding = nil
						free := q.NumFreeFrames()
						next(q)
						if n := len(r.pmd.holding); !errors.Is(q.Dead(), packetio.ErrQueueFailed) || n != 0 {
							t.Fatalf("%s at %d: %v, and %d were sent; want ErrQueueFailed and none", kind, at, q.Dead(), n)
						}
						if which := fmt.Sprintf("address %#x,", va); !strings.Contains(q.Dead().Error(), which) {
							t.Fatalf("%s at %d: %v, and it was %s", kind, at, q.Dead(), which)
						}
						got, _ := q.Reclaim(1<<20, nil)
						if n := q.NumFreeFrames() + len(got); n > own-1 || n < free || q.Stats.Foreign.Load() != 1 || q.PoolRejected() != 0 || q.NumInFlight() < 1 {
							t.Fatalf("%s at %d: %d frames, %d foreign, %d refused, %d in flight", kind, at,
								n, q.Stats.Foreign.Load(), q.PoolRejected(), q.NumInFlight())
						}
					}
				}
			})
		}
	}
}

// A frame that was sent with Transmit is the caller's when it comes back, and no copy
// may go out in it, whichever call came first.
func TestTransmitFromLeavesFramesOfTheCaller(t *testing.T) {
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		for _, transmit := range []func(*Tx, []packetio.Desc) int{
			(*Tx).Transmit,
			func(q *Tx, ds []packetio.Desc) int {
				n, _ := q.TransmitOffload(ds, make([]packetio.Offload, len(ds)))
				return n
			},
		} {
			leavesFramesOfTheCaller(t, build, transmit)
		}
	})
}

func leavesFramesOfTheCaller(t *testing.T, build func(testing.TB, int) *rig, transmit func(*Tx, []packetio.Desc) int) {
	mem := make([]byte, 60)
	r := build(t, 32)
	q := r.tx(t, poolA, 0, 32, 16)
	r.pmd.compThresh = 1 << 20 // frees when it is told to
	q.TransmitFrom(mem, some(8))
	r.pmd.release()
	q.TransmitFrom(mem, some(4)) // these frames are used again
	r.pmd.release()
	mine := slices.Clone(q.Alloc(4))
	for i := range mine {
		mine[i].Len = 60
	}
	if n := transmit(q, mine); n != 4 {
		t.Fatal(n)
	}
	r.pmd.release()
	out, _ := q.Reclaim(100, nil)
	if len(out) != 4 {
		t.Fatalf("%d frames came back", len(out))
	}
	for range 10 {
		q.TransmitFrom(mem, some(16))
		for _, va := range r.pmd.holding {
			for _, d := range out {
				if r.frameOf(va-r.regionVA) == r.frameOf(d.Addr) {
					t.Fatal("a copy went out in a frame the caller has")
				}
			}
		}
		r.pmd.release()
	}
	// Or TransmitFrom gets to them first. Then they are the queue's again, and nothing
	// that goes out in them later comes out of Reclaim.
	q.Free(out)
	q.Complete(100)
	mine = q.Alloc(4)
	for i := range mine {
		mine[i].Len = 60
	}
	if n := transmit(q, mine); n != 4 {
		t.Fatal(n)
	}
	r.pmd.release()
	for range 10 {
		q.TransmitFrom(mem, some(16))
		r.pmd.release()
	}
	if out, _ := q.Reclaim(100, nil); len(out) != 0 || q.NumFreeFrames() != 32 {
		t.Errorf("Reclaim gave the caller %d frames that TransmitFrom had sent, and %d are free", len(out), q.NumFreeFrames())
	}
}

// Frames of another queue that wait for Reclaim take the room, and that counts as a
// full ring.
func TestTransmitFromWithHeldFramesOnly(t *testing.T) {
	const depth = 16
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		r := build(t, 64)
		q := r.tx(t, poolA, 0, 32, depth)
		theirs := make([]packetio.Desc, depth)
		for i := range theirs {
			theirs[i] = packetio.Desc{Addr: uint64((32+i)*r.l.Stride + r.l.DataStart()), Len: 60}
		}
		if n := q.Transmit(theirs); n != depth {
			t.Fatal(n)
		}
		r.pmd.release()
		n, err := q.TransmitFrom(make([]byte, 60), some(4))
		if n != 0 || err != nil || q.Stats.RingFull.Load() != 1 || q.NumHeld() != depth {
			t.Errorf("sent %d, %v, %d times full, %d held", n, err, q.Stats.RingFull.Load(), q.NumHeld())
		}
		q.Reclaim(4, nil)
		if n, _ := q.TransmitFrom(make([]byte, 60), some(depth)); n != 4 {
			t.Errorf("sent %d in the room of 4", n)
		}
	})
}

// With every frame in the caller's hands nothing is sent, and that is counted too.
func TestTransmitFromWithoutFrames(t *testing.T) {
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		q := build(t, 8).tx(t, poolA, 0, 8, 16)
		mine := q.Alloc(8)
		if n, err := q.TransmitFrom(make([]byte, 60), some(4)); n != 0 || err != nil || q.Stats.PoolEmpty.Load() != 1 {
			t.Errorf("sent %d without frames, %v, counted %d", n, err, q.Stats.PoolEmpty.Load())
		}
		q.Free(mine)
		if n, _ := q.TransmitFrom(make([]byte, 60), some(4)); n != 4 {
			t.Errorf("sent %d with them back", n)
		}
	})
}

func TestTransmitFromDoesNotAllocate(t *testing.T) {
	q, _, _ := benchQueue(t, true, 32)
	q.cfg.PMD.(goBurst).returned[poolA] = q.cfg.Returned
	buf, at := q.cfg.Returned.Raw()
	q.cfg.Copier.(interface {
		Reuse([]uint64, *count.Index, uint64, int)
	}).Reuse(buf, at, q.mbufVA+uint64(q.cfg.FirstFrame*q.l.Stride), q.cfg.Frames*q.l.Stride)
	mem, from := make([]byte, 60), some(32)
	if n := testing.AllocsPerRun(1000, func() {
		if k, _ := q.TransmitFrom(mem, from); k != 32 {
			t.Fatal(k)
		}
		giveBack(q, 32)
	}); n != 0 || q.shared {
		t.Errorf("%v allocations a batch, and Transmit was used: %v", n, q.shared)
	}
}

// Several workers send to one port, each on its own queue, from several inputs each.
// The card sends less than they have, stops for a long time, and goes on. Whatever it
// can send is sent, by every queue, and little is copied for nothing.
func TestManyInputsAndACardThatStops(t *testing.T) { eachSender(t, manyInputsAndACardThatStops) }

func manyInputsAndACardThatStops(t *testing.T, build func(testing.TB, int) *rig, send sender) {
	const depth, inputs = 256, 3
	for name, kind := range kinds {
		for _, queues := range []int{1, 4} {
			for _, wire := range []int{8, 40, 1 << 20} { // packets a queue in each turn: too few, and enough
				rnd := rand.New(rand.NewSource(int64(queues * wire)))
				var rs []*rig
				var qs []*Tx
				for range queues {
					r, q := ringRig(t, build, kind, 2*depth, depth)
					rs, qs = append(rs, r), append(qs, q)
				}
				left, sent, built := make([]int, queues), make([]int, queues), 0
				turn := func(finish int) {
					share := finish * queues // the wire is for all of them, and not divided evenly
					for i, q := range qs {
						for range inputs {
							left[i] = min(left[i]+rnd.Intn(33), 64)
							b, n, err := send(rs[i], q, left[i])
							if err != nil {
								t.Fatal(err)
							}
							left[i], sent[i], built = left[i]-n, sent[i]+n, built+b
						}
						k := rnd.Intn(2*finish + 1)
						rs[i].pmd.finish(min(k, share))
						share -= min(k, share)
					}
				}
				at := fmt.Sprintf("%s, %d queues, %d a turn", name, queues, wire)
				for range rounds(500) {
					turn(wire)
				}
				going := slices.Clone(sent)
				for i := range sent {
					if sent[i] < rounds(500)*min(wire, 20)/3 {
						t.Errorf("%s: queue %d sent %d in %d turns", at, i, sent[i], rounds(500))
					}
				}
				// It stops. The rings fill up, and from then on nothing is taken.
				for range 100 {
					turn(0)
				}
				full, wasBuilt := slices.Clone(sent), built
				for range rounds(1000) {
					turn(0)
				}
				if !slices.Equal(sent, full) {
					t.Fatalf("%s: sent %v while the card stood still, after %v", at, sent, full)
				}
				if n := built - wasBuilt; n > rounds(1000)*inputs*queues {
					t.Errorf("%s: %d packets were written in %d calls that sent nothing", at, n, rounds(1000)*inputs*queues)
				}
				// And goes on as before.
				for i, r := range rs {
					r.pmd.finish(len(r.pmd.holding))
					sent[i] = 0
				}
				for range rounds(500) {
					turn(wire)
				}
				for i, q := range qs {
					if sent[i] < going[i]*8/10-2*depth || q.Dead() != nil || q.NumFreeFrames()+q.NumInFlight() != 2*depth {
						t.Errorf("%s: queue %d sent %d after the stop and %d before, %d free and %d in flight, %v",
							at, i, sent[i], going[i], q.NumFreeFrames(), q.NumInFlight(), q.Dead())
					}
					if wire == 1<<20 && q.probe != 0 {
						t.Errorf("%s: queue %d is still careful", at, i)
					}
				}
			}
		}
	}
}
