//go:build linux && cgo && dpdk && (amd64 || arm64)

package queue

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"testing"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk/internal/burst"
	"github.com/atoonk/packetio/dpdk/internal/burst/fakeport"
	"github.com/atoonk/packetio/dpdk/internal/count"
	"github.com/atoonk/packetio/dpdk/internal/mbuf"
)

// The same calls through both, with everything a driver or a callback may do,
// must give the same answers and counters, and the driver the same packets in
// the same frames.
func TestSendFuncInCMatchesGo(t *testing.T) {
	const frames, depth = 64, 48
	rnd := rand.New(rand.NewSource(1))
	counts := map[string]int{}
	framedInC = 0
	for round := 0; round < rounds(3000); round++ {
		rigs := []*rig{newRigSeeded(t, newRig, frames, int64(round)), newRigSeeded(t, newRigC, frames, int64(round))}
		var qs []*Tx
		for _, r := range rigs {
			r.pmd.watch = true
			qs = append(qs, r.tx(t, poolB, 0, frames, depth))
			r.pmd.returned[poolB] = qs[len(qs)-1].cfg.Returned
		}
		for step := 0; step < 12; step++ {
			count := []int{0, 1, 2, 7, 31, 32, 33, 60, 100}[rnd.Intn(9)]
			accept, refuse, thresh := rnd.Intn(40), rnd.Intn(10) == 0, []int{0, 1, 8, 32}[rnd.Intn(4)]
			last, end := -1, 0
			if rnd.Intn(3) == 0 {
				last, end = rnd.Intn(40), []int{0, 0, -1, 1 << 20, qs[0].l.MaxPacket() + 1}[rnd.Intn(5)]
			}
			seed := rnd.Int63()
			var got [2]string
			for i, q := range qs {
				r := rigs[i]
				r.pmd.accept, r.pmd.refuse, r.pmd.compThresh = accept, refuse, thresh
				content := rand.New(rand.NewSource(seed))
				sent, err := q.SendFunc(count, func(i int, frame []byte) int {
					if i == last {
						return end
					}
					n := 1 + content.Intn(len(frame))
					content.Read(frame[:n])
					return n
				})
				if err != nil {
					counts["bad"]++
				} else if sent > 0 && sent < min(count, depth) {
					counts["short"]++
				}
				var holding []uint64
				for _, va := range r.pmd.holding {
					holding = append(holding, va-r.regionVA)
				}
				s := &q.Stats
				got[i] = fmt.Sprintln(sent, err, holding, packets(r.pmd.sentBytes), q.NumInFlight(), q.pool.Len(), s.Packets.Load(), s.Bytes.Load(), s.Batches.Load(),
					s.Completed.Load(), s.RingFull.Load(), s.PoolEmpty.Load(), s.Pokes.Load(), q.PoolRejected(), q.Dead(), r.pmd.fault)
			}
			if got[0] != got[1] {
				t.Fatalf("round %d, step %d:\nGo %sC  %s", round, step, got[0], got[1])
			}
		}
	}
	if framedInC < rounds(10000) || counts["bad"] < rounds(100) || counts["short"] < rounds(1000) {
		t.Errorf("%d batches in C, %v: the calls did not reach every case", framedInC, counts)
	}
}

// The mbuf is byte for byte what Transmit writes.
func TestSendFramesWritesWhatPrepareTxDoes(t *testing.T) {
	a, b := newRigSeeded(t, newRigC, 8, 1), newRigSeeded(t, newRigC, 8, 1)
	c := burst.NewTx(fakeport.Port(), 0, a.regionVA, len(a.region), a.l, poolA)
	fakeport.Accept(1 << 16)
	var starts []uint64
	var lens []uint32
	for f := 0; f < 8; f++ {
		m, n := a.l.MbufOffset(f*a.l.Stride), uint32(60+100*f)
		starts, lens = append(starts, uint64(f*a.l.Stride)), append(lens, n)
		mbuf.PrepareTx(b.region, m, poolA, uint16(b.l.Headroom), n)
		copy(b.region[m:m+16], a.region[m:]) // where the region is
	}
	var s TxStats
	s.InFlight.Store(5)
	if n, fault := c.SendFrames(starts, lens, make([]uint64, 8), &s.Tx); n != 8 || fault != 0 {
		t.Fatalf("sent %d", n)
	}
	if !bytes.Equal(a.region, b.region) {
		t.Error("the mbufs differ")
	}
	if s.Packets.Load() != 8 || s.Bytes.Load() != 8*60+100*28 || s.Batches.Load() != 1 || s.Completed.Load() != 0 ||
		s.InFlight.Load() != 13 {
		t.Errorf("counted %+v", &s.Tx)
	}
	fakeport.Lie(true)
	defer fakeport.Lie(false)
	if n, fault := c.SendFrames(starts, lens, make([]uint64, 8), &s.Tx); n != 0 || fault != count.TooMany || s.Packets.Load() != 8 || s.InFlight.Load() != 13 {
		t.Errorf("believed a driver that took more than it was given: %d", n)
	}
}

// The callback may use the queue itself: what it allocates, frees, sends or
// takes back in between is no part of the batch being built, and neither spoils
// the other.
func TestSendFuncCallbackMayUseTheQueue(t *testing.T) {
	r := newRigC(t, 40)
	r.pmd.watch, r.pmd.compThresh = true, 1
	q := r.tx(t, poolA, 0, 40, 40)
	var mine []packetio.Desc
	inner := 0
	send := func(tag byte, n int, also func(i int)) int {
		k, err := q.SendFunc(n, func(i int, b []byte) int {
			for j := range b[:60] {
				b[j] = tag + byte(i)
			}
			if also != nil {
				also(i)
			}
			return 60
		})
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	if k := send(0, 8, func(i int) {
		switch i {
		case 1:
			mine = append(mine, q.Alloc(4)...)
		case 2:
			q.Free(mine[:1])
			mine = mine[1:]
		case 3:
			inner = send(100, 5, nil)
		case 5:
			q.Complete(3)
		case 6:
			mine[0].Len = 60
			fill := r.region[mine[0].Addr:][:60]
			for j := range fill {
				fill[j] = 200
			}
			if q.Transmit(mine[:1]) != 1 {
				t.Error("Transmit in the callback took nothing")
			}
			mine = mine[1:]
		}
	}); k != 8 || inner != 5 {
		t.Fatalf("sent %d, and %d in the callback", k, inner)
	}
	if r.pmd.fault != nil {
		t.Error(r.pmd.fault)
	}
	// The last burst is what the driver still has, and all of it is right.
	for i, p := range r.pmd.sentBytes {
		if len(p) != 60 || p[0] != byte(i) || p[59] != byte(i) {
			t.Errorf("packet %d is %d bytes of %d", i, len(p), p[0])
		}
	}
	r.pmd.release()
	q.Complete(100)
	if q.NumFreeFrames() != 40-len(mine) || q.NumInFlight() != 0 || q.PoolRejected() != 0 || len(r.pmd.sentBytes) != 0 {
		t.Errorf("%d free with %d kept, %d in flight, %d refused", q.NumFreeFrames(), len(mine), q.NumInFlight(), q.PoolRejected())
	}
}

// A callback that fills the ring leaves no room for the batch it is part of.
func TestSendFuncCallbackMayFillTheRing(t *testing.T) {
	for inner, want := range map[int]int{16: 0, 10: 6} {
		r := newRigC(t, 64)
		r.pmd.ring = txRing{16, onRequest}
		q := r.tx(t, poolA, 0, 64, 16)
		sent := 0
		n, err := q.SendFunc(16, func(i int, _ []byte) int {
			if i == 0 {
				sent, _ = q.SendFunc(inner, func(int, []byte) int { return 60 })
			}
			return 60
		})
		if sent != inner || n != want || err != nil || q.NumInFlight() != 16 {
			t.Errorf("%d in the callback, %d after it, want %d and %d, %d in flight, %v", sent, n, inner, want, q.NumInFlight(), err)
		}
		if q.NumFreeFrames()+q.NumInFlight() != 64 {
			t.Errorf("%d free and %d in flight of 64", q.NumFreeFrames(), q.NumInFlight())
		}
	}
}

// What had come back before the call is room the callback can see and use.
func TestSendFuncCallbackSeesWhatCameBack(t *testing.T) {
	for _, full := range []int{16, 17} {
		for i, build := range []func(testing.TB, int) *rig{newRig, newRigC} {
			var got string
			r := build(t, 64)
			q := r.tx(t, poolA, 0, 64, 16)
			one := func(int, []byte) int { return 60 }
			for q.NumInFlight() < full {
				if n, err := q.SendFunc(16, one); n == 0 || err != nil {
					t.Fatalf("filling the ring: %d, %v", n, err)
				}
			}
			r.pmd.release()
			sent, err := q.SendFunc(4, func(i int, _ []byte) int {
				if i == 0 {
					room, inFlight := q.NumFreeSlots(), q.NumInFlight()
					descs := q.Alloc(8)
					q.Free(descs)
					nested, err := q.SendFunc(1, one)
					got = fmt.Sprint(room, inFlight, len(descs), nested, err)
				}
				return 60
			})
			if want := fmt.Sprint(16, 0, 8, 1, nil); got != want || sent != 4 || err != nil {
				t.Errorf("rig %d, %d had come back: room, in flight, allocated and sent are %s, want %s; then sent %d, %v",
					i, full, got, want, sent, err)
			}
			if q.NumFreeFrames()+q.NumInFlight() != 64 || q.PoolRejected() != 0 {
				t.Errorf("%d free and %d in flight of 64", q.NumFreeFrames(), q.NumInFlight())
			}
		}
	}
}

// Batches that lie across the end of the ring they come back through are counted
// like the others.
func TestSendFuncCountsAcrossTheEndOfTheRing(t *testing.T) {
	r := newRigC(t, 64)
	r.pmd.compThresh = 1
	q := r.tx(t, poolA, 0, 64, 32)
	sent := 0
	for sent < 5*len(q.cfg.Returned.buf) {
		n, err := q.SendFunc(7, func(int, []byte) int { return 60 })
		if n != 7 || err != nil {
			t.Fatalf("%d after %d packets, %v", n, sent, err)
		}
		sent += n
		r.pmd.release()
		if q.NumInFlight() != 7 || q.NumFreeFrames() != 57 || q.Stats.Completed.Load() != uint64(sent-7) {
			t.Fatalf("after %d packets: %d in flight, %d free, %d completed",
				sent, q.NumInFlight(), q.NumFreeFrames(), q.Stats.Completed.Load())
		}
	}
}

// Closing the queue meanwhile sends nothing, and loses nothing.
func TestSendFuncClosedInTheCallback(t *testing.T) {
	r := newRigC(t, 16)
	q := r.tx(t, poolA, 0, 16, 16)
	if n, err := q.SendFunc(4, func(int, []byte) int { q.Close(); return 60 }); n != 0 || err != nil {
		t.Errorf("%d, %v", n, err)
	}
	if q.NumFreeFrames() != 16 || r.pmd.sent != 0 {
		t.Errorf("%d free, %d sent", q.NumFreeFrames(), r.pmd.sent)
	}
}

// A queue that fails while the callback runs sends nothing, and loses nothing.
func TestSendFuncFailedInTheCallback(t *testing.T) {
	r := newRigC(t, 16)
	q := r.tx(t, poolA, 0, 16, 16)
	n, _ := q.SendFunc(4, func(int, []byte) int { q.fail(errors.New("x")); return 60 })
	if n != 0 || r.pmd.sent != 0 || q.NumFreeFrames() != 16 {
		t.Errorf("%d sent on a dead queue", n)
	}
}

// The Framer knows nothing of checksums, so a device that computes them must not use it.
func TestSendFuncAsksForChecksums(t *testing.T) {
	r := newRigC(t, 16)
	q := r.txOffload(t, poolA, 0, 16, 16, true, false)
	pkt := make([]byte, 60)
	pkt[12], pkt[14], pkt[17], pkt[23] = 8, 0x45, 46, 17
	n, _ := q.SendFunc(1, func(_ int, b []byte) int { return copy(b, pkt) })
	if n != 1 || mbuf.OlFlags(r.region, int(r.pmd.holding[0]-r.regionVA)) == 0 {
		t.Errorf("%d sent without asking for checksums", n)
	}
}

// A callback that sends with the same queue, also where the device computes
// checksums and the packets go by way of descriptors.
func TestSendFuncInsideSendFunc(t *testing.T) {
	for _, csum := range []bool{false, true} {
		r := newRigC(t, 16)
		r.pmd.watch = true
		q := r.txOffload(t, poolA, 0, 16, 16, csum, false)
		send := func(tag byte, also func(i int)) int {
			n, err := q.SendFunc(4, func(i int, b []byte) int {
				clear(b[:60])
				b[0] = tag + byte(i)
				also(i)
				return 60
			})
			if err != nil {
				t.Fatal(err)
			}
			return n
		}
		inner := 0
		n := send(0, func(i int) {
			if i == 1 {
				inner = send(100, func(int) {})
			}
		})
		var tags []byte
		for _, p := range r.pmd.sentBytes {
			tags = append(tags, p[0])
		}
		if n != 4 || inner != 4 || !bytes.Equal(tags, []byte{100, 101, 102, 103, 0, 1, 2, 3}) {
			t.Errorf("checksums %v: sent %d, and %d inside: packets %v", csum, n, inner, tags)
		}
		r.pmd.release()
		q.Complete(16)
		seen := map[uint64]bool{}
		for _, a := range q.pool.Pop(16, nil) {
			seen[a] = true
		}
		if len(seen) != 16 || q.PoolRejected() != 0 {
			t.Errorf("checksums %v: %d of 16 frames are back, %d refused", csum, len(seen), q.PoolRejected())
		}
	}
}

// The largest count means as many as there is room for, on every call.
func TestSendFuncWithTheLargestCount(t *testing.T) {
	for _, csum := range []bool{false, true} {
		r := newRigC(t, 16)
		q := r.txOffload(t, poolA, 0, 16, 8, csum, false)
		for i := 0; i < 20; i++ {
			if n, err := q.SendFunc(math.MaxInt, func(int, []byte) int { return 60 }); n != 8 || err != nil {
				t.Fatalf("checksums %v: call %d sent %d, %v", csum, i, n, err)
			}
			r.pmd.release()
		}
	}
}

func TestSendFuncDoesNotAllocate(t *testing.T) {
	q, _, _ := benchQueue(t, true, 32)
	q.cfg.PMD.(goBurst).returned[poolA] = q.cfg.Returned
	pkt := make([]byte, 60)
	if n := testing.AllocsPerRun(1000, func() {
		if k, _ := q.SendFunc(32, func(_ int, b []byte) int { return copy(b, pkt) }); k != 32 {
			t.Fatal(k)
		}
		giveBack(q, 32)
	}); n != 0 {
		t.Errorf("%v allocations a batch", n)
	}
}

// giveBack is a driver that has finished with the last batch.
func giveBack(q *Tx, n int) { q.cfg.Returned.Push(q.lastMbufs(n)) }

// packets sums up what is in a list of them.
func packets(list [][]byte) string {
	h := sha256.New()
	for _, p := range list {
		fmt.Fprintln(h, len(p))
		h.Write(p)
	}
	return fmt.Sprintf("%d packets %x", len(list), h.Sum(nil)[:8])
}

func BenchmarkSendFunc(b *testing.B) {
	for _, n := range []int{1, 8, 32, 256} {
		for _, inC := range []bool{false, true} {
			b.Run(fmt.Sprintf("batch=%d/frames=%v", n, inC), func(b *testing.B) {
				q, _, _ := benchQueue(b, true, n)
				if !inC {
					q.cfg.Framer = nil
				}
				pkt := make([]byte, 60)
				build := func(_ int, f []byte) int { return copy(f, pkt) }
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if k, _ := q.SendFunc(n, build); k != n {
						b.Fatal(k)
					}
					giveBack(q, n)
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/pkt")
			})
		}
	}
}

// lastMbufs is the last batch as the driver was given it.
func (t *Tx) lastMbufs(n int) []uint64 {
	if t.cfg.Framer != nil {
		return t.work.mbufs[:n]
	}
	return t.mbufs[:n]
}

// One frame of another queue in a batch costs that frame alone, and is counted.
func TestRecycleRefusesOneFrameOfAnother(t *testing.T) {
	r := newRigC(t, 48)
	q := r.rx(t, poolA, 0, 32, 32)
	q.Fill(8)
	vas := make([]uint64, 8)
	if !q.cfg.Supply.PopBulk(vas, 8) {
		t.Fatal("the supply is short")
	}
	free := q.NumFreeFrames()
	descs := make([]packetio.Desc, 0, 9)
	for i, va := range vas {
		if i == 3 {
			descs = append(descs, packetio.Desc{Addr: uint64(40 * q.l.Stride), Len: 60})
		}
		descs = append(descs, packetio.Desc{Addr: va - r.regionVA + 256, Len: 60})
	}
	q.Recycle(descs)
	if q.NumFreeFrames() != free+8 || q.PoolRejected() != 1 {
		t.Errorf("%d of 8 came back, %d refused, want 8 and 1", q.NumFreeFrames()-free, q.PoolRejected())
	}
}
