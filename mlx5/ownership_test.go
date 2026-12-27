//go:build linux && cgo && mlx5 && (amd64 || arm64)

package mlx5

import (
	"fmt"
	"math"
	"math/rand"
	"slices"
	"testing"
	"unsafe"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/internal/pool"
	"github.com/atoonk/packetio/mlx5/internal/mocknic"
	"github.com/atoonk/packetio/mlx5/internal/ring"
	"github.com/atoonk/packetio/mlx5/internal/wqe"
)

// How the test's rings describe packets to the NIC.
const (
	ordinary = iota // one entry a packet
	copied          // several packets copied into an entry
	pointers        // several packets pointed at from an entry
)

// mockTx is a queue whose hardware is the software NIC.
func mockTx(t testing.TB, reg *region, first, frames, rings, blocks, kind int) (*TxQueue, []*mocknic.TxNIC) {
	t.Helper()
	q := &TxQueue{dev: &Device{region: reg}, pool: pool.New(first, frames, reg.frameSize)}
	var nics []*mocknic.TxNIC
	for i := 0; i < rings; i++ {
		sq, cq := make([]byte, blocks*wqe.WQEBB), make([]byte, blocks*wqe.CQESize)
		dbrec, cqDbrec, uar := new([2]uint32), new(uint32), new(uint64)
		nic, err := mocknic.NewTx(mocknic.TxConfig{SQ: sq, CQ: cq, SQDbrec: &dbrec[wqe.SndDBR],
			CQDbrec: cqDbrec, UAR: uar, Region: reg.b, RegionVA: reg.va(), LKey: 7, QPN: 9})
		if err != nil {
			t.Fatal(err)
		}
		nic.Discard = true
		cfg := ring.TxConfig{SQ: sq, CQ: cq, SQDbrec: &dbrec[wqe.SndDBR], CQDbrec: cqDbrec,
			UAR: unsafe.Pointer(uar), QPN: 9, LKey: 7, Region: reg.b, RegionVA: reg.va(),
			FrameSize: reg.frameSize}
		if kind == ordinary {
			cfg.InlineLen = wqe.EthL2InlineHeaderSize
		} else {
			cfg.MultiPacket, cfg.MultiPacketMaxLen, cfg.MultiPacketPointer = true, 192, kind == pointers
		}
		r, err := ring.NewTx(cfg)
		if err != nil {
			t.Fatal(err)
		}
		q.rings, nics = append(q.rings, r), append(nics, nic)
	}
	return q, nics
}

func mockRegion(t testing.TB, frames int) *region {
	t.Helper()
	reg, err := newRegion(frames, 2048, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { reg.close() })
	return reg
}

// One queue sends received frames of two receive queues, allocated frames and
// SendFunc's, at random, over one ring and over four. After every call the test
// knows who should have each frame, and that this is what the queue counts. Half
// the runs ask Reclaim for one frame at a time, all the time, and no finished
// frame may wait too long there.
func TestMixedUseKeepsEveryFrame(t *testing.T) {
	var forwarded, generated, short, held, kept, failed, over, longest int
	for seed := int64(1); seed <= 60; seed++ {
		rnd := rand.New(rand.NewSource(seed))
		rings, kind := []int{1, 4}[seed%2], int(seed/2%3)
		const own, foreign, size = 96, 192, 2048
		reg := mockRegion(t, own+foreign)
		q, nics := mockTx(t, reg, 0, own, rings, 16, kind)
		pressed, waited := seed%4 >= 2, map[uint64]int{}
		if seed%7 == 0 && !pressed {
			nics[0].FailAfter = 50 + rnd.Intn(200)
		}
		// Every frame is in one of these: the queue's pool, the caller's hands,
		// a receive queue, or sent. sent says how.
		caller, sent, atRx := map[uint64]bool{}, map[uint64]string{}, map[uint64]bool{}
		for f := uint64(own); f < own+foreign; f++ {
			atRx[f] = true
		}
		op := ""
		// What Alloc returned last, and a copy of it.
		var lent, was []packetio.Desc
		fatal := func(format string, args ...any) {
			t.Helper()
			t.Fatalf("seed %d (%d rings, kind %d), %s: %s", seed, rings, kind, op, fmt.Sprintf(format, args...))
		}
		look := func() {
			t.Helper()
			if !slices.Equal(lent, was) {
				fatal("Alloc returned %v, and the slice now says %v", was, lent)
			}
			for _, a := range q.pool.Pop(q.pool.Len(), nil) {
				f := a / size
				if caller[f] {
					fatal("frame %d is free, and the caller has it", f)
				}
				delete(sent, f)
				q.pool.Push(a)
			}
			if n := q.pool.Len() + len(caller) + len(atRx) + len(sent); n != own+foreign {
				fatal("%d of %d frames are somewhere: %d free, %d the caller's, %d received, %d sent",
					n, own+foreign, q.pool.Len(), len(caller), len(atRx), len(sent))
			}
			if q.NumInFlight() != len(sent) || q.pool.Rejected() != 0 {
				fatal("%d in flight, %d sent, %d refused", q.NumInFlight(), len(sent), q.pool.Rejected())
			}
			for _, n := range nics {
				if len(n.Violations) != 0 {
					fatal("the NIC says %v", n.Violations)
				}
			}
		}
		take := func(ds []packetio.Desc) {
			for _, d := range ds {
				f := d.Addr / size
				if caller[f] || sent[f] == "SendFunc" {
					fatal("gave the caller frame %d, which it has: %v, or was sent by %q", f, caller[f], sent[f])
				}
				delete(sent, f)
				caller[f] = true
			}
		}
		numHeld := func() (n int) {
			for _, r := range q.rings {
				n += r.NumHeld()
			}
			return n
		}
		reclaim := func(max int) {
			had := q.NumInFlight()
			first := packetio.Desc{Addr: 1, Len: 2, Options: 3}
			out := q.Reclaim(max, []packetio.Desc{first})
			done := had - q.NumInFlight()
			if out[0] != first || len(out)-1 > done || max == 0 && done != 0 {
				fatal("Reclaim(%d) dealt with %d and gave %d", max, done, len(out)-1)
			}
			if done > max {
				over++ // the last batch is not split
			}
			kept += done - (len(out) - 1)
			take(out[1:])
			if pressed && max > 0 {
				// The NIC is done with everything here. A ring is asked for one frame
				// at least in as many calls as there are rings.
				for f := range sent {
					if waited[f]++; waited[f] > rings*q.rings[0].Capacity() {
						fatal("frame %d has waited for %d calls of Reclaim", f, waited[f])
					}
					if waited[f] > longest {
						longest = waited[f]
					}
				}
			}
			for _, a := range q.pool.Pop(q.pool.Len(), nil) {
				if sent[a/size] == "Transmit" {
					fatal("kept frame %d, which the caller sent", a/size)
				}
				q.pool.Push(a)
			}
		}
		for step := 0; step < 500; step++ {
			switch rnd.Intn(9) {
			case 0:
				op = fmt.Sprintf("step %d, receive", step)
				for f := uint64(own); f < own+foreign; f++ {
					if atRx[f] && rnd.Intn(8) == 0 {
						delete(atRx, f)
						caller[f] = true
					}
				}
			case 1:
				op = fmt.Sprintf("step %d, Alloc", step)
				lent = q.Alloc(rnd.Intn(12))
				was = slices.Clone(lent)
				take(lent)
			case 2, 3:
				op = fmt.Sprintf("step %d, Transmit", step)
				var ds []packetio.Desc
				for f := uint64(0); f < own+foreign; f++ {
					if caller[f] && rnd.Intn(3) == 0 {
						ds = append(ds, packetio.Desc{Addr: f*size + 64, Len: 60 + uint32(rnd.Intn(300)), Options: rnd.Uint32()})
					}
				}
				rnd.Shuffle(len(ds), func(i, j int) { ds[i], ds[j] = ds[j], ds[i] })
				if len(ds) > 0 && rnd.Intn(4) == 0 {
					ds[rnd.Intn(len(ds))].Len = size + 1 // the batch ends there
				}
				room := q.NumFreeSlots()
				n := q.Transmit(ds)
				if n > room {
					fatal("sent %d with room for %d", n, room)
				}
				if n < len(ds) {
					short++
				}
				for _, d := range ds[:n] {
					f := d.Addr / size
					delete(caller, f)
					sent[f] = "Transmit"
					waited[f] = 0
					if f >= own {
						forwarded++
					}
				}
			case 4, 5:
				op = fmt.Sprintf("step %d, SendFunc", step)
				stop, before := rnd.Intn(16), numHeld()
				used := map[int]uint64{}
				base := uintptr(unsafe.Pointer(&reg.b[0]))
				n, _ := q.SendFunc(1+rnd.Intn(12), func(i int, b []byte) int {
					used[i] = uint64(uintptr(unsafe.Pointer(&b[0]))-base) / size
					if i == stop {
						return []int{0, -1}[rnd.Intn(2)]
					}
					return 60
				})
				// SendFunc completes first, so a frame it got may still be in the
				// test's list from its last time out.
				for _, f := range used {
					delete(sent, f)
				}
				for i := 0; i < n; i++ {
					sent[used[i]] = "SendFunc"
					waited[used[i]] = 0
				}
				held += numHeld() - before
				generated += n
			case 6:
				op = fmt.Sprintf("step %d, NIC", step)
				nic := nics[rnd.Intn(rings)]
				nic.BlocksPerPoll = rnd.Intn(5)
				nic.Poll()
			case 7:
				op = fmt.Sprintf("step %d, Complete", step)
				before := numHeld()
				if want, n := q.NumCompleted(), q.Complete(1<<20); n != want || q.NumCompleted() != 0 {
					fatal("dealt with %d of %d and left %d", n, want, q.NumCompleted())
				}
				held += numHeld() - before
			case 8:
				op = fmt.Sprintf("step %d, Reclaim", step)
				if rnd.Intn(3) > 0 && !pressed {
					reclaim([]int{0, 1, 5, 1 << 20}[rnd.Intn(4)])
					break
				}
				for f := range caller { // give everything back
					delete(caller, f)
					if f >= own {
						atRx[f] = true
						continue
					}
					q.Free([]packetio.Desc{{Addr: f * size}})
				}
			}
			look()
			if pressed {
				op += " and Reclaim"
				for _, nic := range nics {
					nic.BlocksPerPoll = 0
					nic.Poll()
				}
				reclaim(1)
				look()
			}
		}
		if q.failedInfo() != nil {
			failed++
		}

		// Closed with frames still on their way: they all come back.
		op = "after Close"
		if err := q.Close(); err != nil {
			t.Fatal(err)
		}
		if n := q.Transmit([]packetio.Desc{{Addr: 0, Len: 60}}); n != 0 || q.NumFreeSlots() != 0 {
			fatal("a closed queue sent %d and has room for %d", n, q.NumFreeSlots())
		}
		reclaim(3)
		look()
		q.Complete(2)
		look()
		reclaim(1 << 20)
		look()
		if len(sent) != 0 {
			fatal("%d frames never came back", len(sent))
		}
		q.gone.Store(true)
		if q.Reclaim(1, nil) != nil || q.Complete(1) != 0 || q.NumCompleted() != 0 {
			fatal("the queue of a closed device hands out frames")
		}
	}
	for what, n := range map[string]int{"forwarded frames": forwarded, "SendFunc frames": generated,
		"short sends": short, "held frames": held, "SendFunc frames Reclaim kept": kept,
		"failed queue": failed, "batch past max": over,
		"frame that waited": longest} {
		if n == 0 {
			t.Errorf("the runs reached no %s", what)
		}
	}
}

// Held frames use up the slots of a ring, however short the entries they were
// sent in, and Reclaim makes room again.
func TestHeldFramesTakeUpRoom(t *testing.T) {
	for kind := ordinary; kind <= pointers; kind++ {
		const own, foreign = 8, 1024
		reg := mockRegion(t, own+foreign)
		q, nics := mockTx(t, reg, 0, own, 1, 16, kind)
		sent, empty := 0, q.NumFreeSlots()
		for i := 0; i < foreign; i++ {
			if q.Transmit([]packetio.Desc{{Addr: uint64(own+i) * 2048, Len: 60}}) == 0 {
				break
			}
			sent++
			nics[0].Poll()
			q.Complete(1 << 20)
		}
		if sent < 16 || sent > 256 || q.NumFreeSlots() != 0 {
			t.Fatalf("kind %d: sent %d without Reclaim, and there is room for %d", kind, sent, q.NumFreeSlots())
		}
		if st, _ := q.Stats(); st.Backend["held"] != uint64(sent) {
			t.Errorf("kind %d: sent %d, and Stats says %d are held", kind, sent, st.Backend["held"])
		}
		if n, err := q.SendFunc(1, func(int, []byte) int { return 60 }); n != 0 || err != nil {
			t.Errorf("kind %d: sent %d with no room: %v", kind, n, err)
		}
		if back := q.Reclaim(5, nil); len(back) != 5 || q.NumFreeSlots() != min(5, empty) {
			t.Errorf("kind %d: %d came back, and there is room for %d", kind, len(back), q.NumFreeSlots())
		}
	}
}

func TestMixedUseDoesNotAllocate(t *testing.T) {
	reg := mockRegion(t, 128)
	q, nics := mockTx(t, reg, 0, 64, 1, 64, pointers)
	ds := []packetio.Desc{{Addr: 100 * 2048, Len: 60}, {Addr: 101 * 2048, Len: 60}}
	out := make([]packetio.Desc, 0, 128)
	build := func(int, []byte) int { return 60 }
	q.addrs, q.alloc = make([]uint64, 0, 64), make([]packetio.Desc, 0, 64)
	round := func() {
		q.Transmit(ds)
		q.SendFunc(8, build)
		nics[0].Poll()
		out = q.Reclaim(64, out[:0])
	}
	for i := 0; i < 10; i++ {
		round()
	}
	if n := testing.AllocsPerRun(200, round); n != 0 {
		t.Errorf("%v allocations a round", n)
	}
}

// With a completion for every packet there is no batch to take a call past max,
// so every count is exact: over what is held, what has just finished, several
// rings, and what was on its way when the queue was closed.
func TestReclaimCountsExactly(t *testing.T) {
	const own, foreign = 8, 64
	reg := mockRegion(t, own+foreign)
	q, nics := mockTx(t, reg, 0, own, 2, 16, ordinary)
	next := uint64(own)
	send := func(n int, nic bool) {
		t.Helper()
		for i := 0; i < n; i++ {
			if q.Transmit([]packetio.Desc{{Addr: next * 2048, Len: 60}}) != 1 {
				t.Fatal("no room")
			}
			next++
			if nic {
				nics[0].Poll()
				nics[1].Poll()
			}
		}
	}
	want := func(what string, max, got, inFlight, completed int) {
		t.Helper()
		if back := q.Reclaim(max, nil); len(back) != got || q.NumInFlight() != inFlight || q.NumCompleted() != completed {
			t.Errorf("%s: Reclaim(%d) gave %d and left %d, of which %d are finished; want %d, %d and %d",
				what, max, len(back), q.NumInFlight(), q.NumCompleted(), got, inFlight, completed)
		}
	}
	send(6, true)
	if n := q.Complete(4); n != 4 || q.NumCompleted() != 2 {
		t.Fatalf("Complete(4) dealt with %d and left %d", n, q.NumCompleted())
	}
	want("held on the first ring", 2, 2, 4, 2)
	want("held and finished on the second", 2, 2, 2, 1)
	want("the last of both", 3, 2, 0, 0)

	send(6, true)
	want("only finished frames", 4, 4, 2, 2)

	send(6, false)
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	if n := q.NumCompleted(); n != 8 {
		t.Errorf("%d of 8 are finished after Close", n)
	}
	want("closed", 3, 3, 5, 5)
	want("closed", 1, 1, 4, 4)
	q.gone.Store(true)
	want("the device closed", 10, 0, 4, 0)
}

// Frames that are finished come back however busy the queue is, also to a caller
// that asks for one at a time while it sends another. Complete goes round the
// rings in the same way.
func TestOldFramesAreNotOvertaken(t *testing.T) {
	const own, foreign, old = 32, 32, 8
	for _, c := range []struct {
		name  string
		rings int
		hold  bool // Complete finds the frames before Reclaim does
		own   bool // and there is nothing but Complete
	}{
		{name: "held", rings: 1, hold: true},
		{name: "held on another ring", rings: 2, hold: true},
		{name: "finished on another ring", rings: 2},
		{name: "finished on another of four", rings: 4},
		{name: "Complete", rings: 4, own: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			q, nics := mockTx(t, mockRegion(t, own+foreign), 0, own, c.rings, 32, ordinary)
			turn := 0
			// send uses the ring it is told to, by sending nothing on the others.
			send := func(ring int, d packetio.Desc) {
				t.Helper()
				for ; turn%c.rings != ring; turn++ {
					q.Transmit(nil)
				}
				turn++
				d.Len = 60
				if q.Transmit([]packetio.Desc{d}) != 1 {
					t.Fatal("no room")
				}
				nics[ring].Poll()
				if c.hold {
					q.Complete(1 << 10)
				}
			}
			last := q.rings[c.rings-1]
			left := func() int { return last.InFlight() + last.NumHeld() }
			for i := 0; i < old; i++ {
				d := packetio.Desc{Addr: uint64(own+i) * 2048}
				if c.own {
					d = q.Alloc(1)[0]
				}
				send(c.rings-1, d)
			}
			spare := uint64(own+old) * 2048
			if c.rings == 1 {
				// New frames are on the same ring, so the old are known by address.
				mine := old
				left = func() int { return mine }
				for i := 0; i < old; i++ {
					send(0, packetio.Desc{Addr: spare})
					back := q.Reclaim(1, nil)
					if len(back) != 1 || back[0].Addr >= spare {
						t.Fatalf("call %d of Reclaim gave %v, and the old frames are below %#x", i, back, spare)
					}
					mine--
					spare += 2048
				}
			}
			for i := 0; left() > 0; i++ {
				if i > (old+1)*c.rings {
					t.Fatalf("%d of %d frames have not come back after %d calls", left(), old, i)
				}
				if c.own {
					send(0, q.Alloc(1)[0])
					if n := q.Complete(1); n != 1 {
						t.Fatalf("Complete(1) dealt with %d", n)
					}
					continue
				}
				send(0, packetio.Desc{Addr: spare})
				spare = q.Reclaim(1, nil)[0].Addr
			}
		})
	}
}

// A callback that sends with the same queue: both batches go out whole, and every
// frame comes back once.
func TestSendFuncInsideSendFunc(t *testing.T) {
	for kind := ordinary; kind <= pointers; kind++ {
		reg := mockRegion(t, 16)
		q, nics := mockTx(t, reg, 0, 16, 1, 64, kind)
		for i := 0; i < 5; i++ { // the largest count is as many as there are, every time
			if n, err := q.SendFunc(math.MaxInt, func(int, []byte) int { return 60 }); n != 16 || err != nil {
				t.Fatalf("kind %d: call %d sent %d, %v", kind, i, n, err)
			}
			nics[0].Poll()
		}
		q.Complete(16)
		inner := 0
		n, err := q.SendFunc(4, func(i int, _ []byte) int {
			if i == 1 {
				inner, _ = q.SendFunc(4, func(int, []byte) int { return 60 })
			}
			return 60
		})
		if n != 4 || inner != 4 || err != nil {
			t.Fatalf("kind %d: sent %d, and %d inside, %v", kind, n, inner, err)
		}
		nics[0].Poll()
		q.Complete(16)
		seen := map[uint64]bool{}
		for _, a := range q.pool.Pop(16, nil) {
			seen[a] = true
		}
		if len(seen) != 16 || q.pool.Rejected() != 0 {
			t.Errorf("kind %d: %d of 16 frames are back, %d refused", kind, len(seen), q.pool.Rejected())
		}
	}
}
