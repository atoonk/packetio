package queue

import (
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/atoonk/packetio"
)

// SendFunc and TransmitFrom offer the driver the whole batch, take back what it
// refuses, and are more careful after that.

func sixty(int, []byte) int { return 60 }

// sender sends n packets of 60 bytes in q's own frames, and says how many it wrote.
type sender func(r *rig, q *Tx, n int) (built, sent int, err error)

// mark is different for each TransmitFrom.
var mark uint64 = 1 << 63

var senders = map[string]sender{
	"SendFunc": func(_ *rig, q *Tx, n int) (built, sent int, err error) {
		sent, err = q.SendFunc(n, func(int, []byte) int { built++; return 60 })
		return built, sent, err
	},
	"TransmitFrom": func(r *rig, q *Tx, n int) (built, sent int, err error) {
		// A copy leaves this in its frame, whatever becomes of the packet.
		mark++
		mem := binary.LittleEndian.AppendUint64(nil, mark)
		sent, err = q.TransmitFrom(append(mem, make([]byte, 60-len(mem))...), some(n))
		for i := range q.cfg.Frames {
			at := (q.cfg.FirstFrame+i)*r.l.Stride + r.l.DataStart()
			if binary.LittleEndian.Uint64(r.region[at:]) == mark {
				built++
			}
		}
		return built, sent, err
	},
}

// some is n packets that are all in the same place.
func some(n int) []packetio.Desc {
	ds := make([]packetio.Desc, n)
	for i := range ds {
		ds[i].Len = 60
	}
	return ds
}

// eachSender runs a test for both, with Go only and with C.
func eachSender(t *testing.T, test func(t *testing.T, build func(testing.TB, int) *rig, send sender)) {
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		for name, send := range senders {
			t.Run(name, func(t *testing.T) { test(t, build, send) })
		}
	})
}

// strangers are frames of the region that q does not own, ready to send.
func strangers(r *rig, q *Tx, n int) []packetio.Desc {
	var ds []packetio.Desc
	for i := range n {
		ds = append(ds, packetio.Desc{Addr: uint64((q.cfg.FirstFrame+q.cfg.Frames+i)*r.l.Stride) + q.dataStart, Len: 60})
	}
	return ds
}

// A driver frees what is finished only once it is given the batch. It then has
// room for all of it, so all of it goes in one burst.
func TestSendFuncOffersTheWholeBatch(t *testing.T) { eachSender(t, sendFuncOffersTheWholeBatch) }

func sendFuncOffersTheWholeBatch(t *testing.T, build func(testing.TB, int) *rig, send sender) {
	const batch = 32
	for name, kind := range kinds {
		for _, depth := range []int{64, 90, 256} {
			r, q := ringRig(t, build, kind, 2*depth, depth)
			for turn := range 100 {
				if _, n, err := send(r, q, batch); n != batch || err != nil {
					t.Fatalf("%s, depth %d, turn %d: sent %d, %v", name, depth, turn, n, err)
				}
				r.pmd.finish(depth)
			}
			if len(r.pmd.offers) != 100 {
				t.Errorf("%s, depth %d: %d bursts for 100 batches", name, depth, len(r.pmd.offers))
			}
		}
	}
}

// Wherever the driver stops, the packets before that are sent in order, and the
// frames of the others are free again, once each.
func TestSendFuncTakesBackWhatIsRefused(t *testing.T) { eachWay(t, sendFuncTakesBackWhatIsRefused) }

func sendFuncTakesBackWhatIsRefused(t *testing.T, build func(testing.TB, int) *rig) {
	const batch, depth, frames = 40, 48, 64
	for _, csum := range []bool{false, true} {
		for take := 0; take <= batch; take++ {
			r := build(t, frames)
			r.pmd.watch, r.pmd.accept, r.pmd.refuse = true, take, take == 0
			q := r.txOffload(t, poolA, 0, frames, depth, csum, false)
			built, bytes := 0, uint64(0)
			n, err := q.SendFunc(batch, func(i int, b []byte) int {
				if i != built {
					t.Fatalf("packet %d was built after %d", i, built)
				}
				built++
				clear(b[:60+i])
				b[0] = byte(i)
				if i < take {
					bytes += uint64(60 + i)
				}
				return 60 + i
			})
			at := fmt.Sprintf("checksums %v, %d taken", csum, take)
			if n != take || err != nil || built != batch {
				t.Fatalf("%s: sent %d of %d, %v", at, n, built, err)
			}
			for i, p := range r.pmd.sentBytes {
				if len(p) != 60+i || p[0] != byte(i) {
					t.Fatalf("%s: packet %d is packet %d, with %d bytes", at, i, p[0], len(p))
				}
			}
			s := &q.Stats
			full, batches := uint64(0), uint64(1)
			if take == 0 {
				full, batches = 1, 0
			}
			if s.Packets.Load() != uint64(take) || s.Bytes.Load() != bytes || s.RingFull.Load() != full ||
				s.Batches.Load() != batches || q.NumInFlight() != take {
				t.Errorf("%s: counted %+v", at, s)
			}
			seen := map[uint64]bool{}
			for _, va := range r.pmd.holding {
				seen[(va-r.regionVA)/uint64(r.l.Stride)] = true
			}
			for _, a := range q.pool.Pop(frames, nil) {
				seen[a/uint64(r.l.Stride)] = true
				q.pool.Push(a)
			}
			if len(seen) != frames || q.NumFreeFrames() != frames-take || q.PoolRejected() != 0 || r.pmd.fault != nil {
				t.Fatalf("%s: %d frames of %d found, %d free, %v", at, len(seen), frames, q.NumFreeFrames(), r.pmd.fault)
			}
			// And the queue goes on as if nothing had happened.
			r.pmd.accept, r.pmd.refuse = 0, false
			r.pmd.release()
			if n, err := q.SendFunc(depth, sixty); n != depth || err != nil || q.NumFreeFrames() != frames-depth {
				t.Fatalf("%s: then sent %d, %v, %d free", at, n, err, q.NumFreeFrames())
			}
		}
	}
}

// A driver that takes nothing is asked once a call, for as long as it takes.
func TestSendFuncOnAFullRing(t *testing.T) { eachSender(t, sendFuncOnAFullRing) }

func sendFuncOnAFullRing(t *testing.T, build func(testing.TB, int) *rig, send sender) {
	const depth, batch = 64, 32
	for name, kind := range kinds {
		r, q := ringRig(t, build, kind, 2*depth, depth)
		for {
			if _, n, _ := send(r, q, batch); n == 0 {
				break
			}
		}
		out, full := q.NumInFlight(), q.Stats.RingFull.Load()
		r.pmd.offers = nil
		for i := range 1000 {
			// The driver may be asked to free what it has as well.
			if _, n, err := send(r, q, batch); n != 0 || err != nil || q.NumInFlight() != out || q.NumFreeFrames() != 2*depth-out {
				t.Fatalf("%s, turn %d: sent %d, %v, %d in flight, %d free", name, i, n, err, q.NumInFlight(), q.NumFreeFrames())
			}
		}
		if n := q.Stats.RingFull.Load() - full; n != 1000 || len(r.pmd.offers) != 1000 {
			t.Errorf("%s: full %d times, and asked %d times, in 1000 turns", name, n, len(r.pmd.offers))
		}
	}
}

// After a full ring it does not take long until whole batches go again, each in
// one burst, however long the ring was full.
func TestSendFuncOffersWholeBatchesAgain(t *testing.T) {
	eachSender(t, sendFuncOffersWholeBatchesAgain)
}

func sendFuncOffersWholeBatchesAgain(t *testing.T, build func(testing.TB, int) *rig, send sender) {
	const depth, batch = 256, 32
	for name, kind := range kinds {
		for _, wire := range []int{0, 1, 3, 8, 20} {
			r, q := ringRig(t, build, kind, 2*depth, depth)
			for range 2000 {
				send(r, q, batch)
				r.pmd.finish(wire)
			}
			if q.pause > 63 {
				t.Errorf("%s, %d finish a turn: it waits %d calls", name, wire, q.pause)
			}
			most, short := 63+10, 0
			if wire == 0 {
				most = 10 // to be refused says nothing about the room, so there is no wait
			}
			for turn := range 1000 {
				r.pmd.finish(depth)
				if _, n, err := send(r, q, batch); err != nil {
					t.Fatal(err)
				} else if n < batch {
					short = turn + 1
				}
			}
			if q.probe != 0 || q.pause != 0 {
				t.Errorf("%s, %d had finished a turn: still careful after 1000 whole batches", name, wire)
			}
			if short > most {
				t.Errorf("%s, %d had finished a turn: call %d after that was still short", name, wire, short)
			}
		}
	}
}

// On a ring that stays full SendFunc has few packets built that the driver then
// refuses. The caller here offers what is left of a batch again, up to 16 times.
func TestSendFuncBuildsLittleForNothing(t *testing.T) { eachSender(t, sendFuncBuildsLittleForNothing) }

func sendFuncBuildsLittleForNothing(t *testing.T, build func(testing.TB, int) *rig, send sender) {
	// Built for 100 sent. Cut to the known room it is 100, 109 to 122, and 100 with
	// one packet a call.
	most := map[string]int{"on request": 104, "when low": 123, "when short": 180}
	for name, kind := range kinds {
		for _, wire := range []int{4, 8, 16, 32} {
			r, q := ringRig(t, build, kind, 2048, 1024)
			built, sent, calls := 0, 0, 0
			for turn := range 200 + rounds(800) {
				if turn == 200 {
					built, sent, calls = 0, 0, 0
				}
				for left, try := 64, 0; left > 0 && try < 16; try++ {
					b, n, _ := send(r, q, left)
					built += b
					left -= n
					sent += n
					calls++
					r.pmd.finish(wire)
				}
			}
			if sent != rounds(800)*64 || built*100 > most[name]*sent || calls > sent/wire {
				t.Errorf("%s, %d finish a call: %d built and %d sent in %d calls", name, wire, built, sent, calls)
			}
		}
	}
}

// Frames kept for Reclaim take up room for SendFunc as they do for Transmit.
func TestSendFuncLeavesRoomForHeldFrames(t *testing.T) {
	eachSender(t, sendFuncLeavesRoomForHeldFrames)
}

func sendFuncLeavesRoomForHeldFrames(t *testing.T, build func(testing.TB, int) *rig, send sender) {
	const depth = 8
	for held := 1; held <= depth; held++ {
		r, q := ringRig(t, build, whenShort, 2*depth, depth)
		if n := q.Transmit(strangers(r, q, held)); n != held {
			t.Fatal(n)
		}
		r.pmd.finish(held)
		r.pmd.drop(held)
		built, n, err := send(r, q, depth)
		if want := depth - held; n != want || built != want || err != nil || q.NumHeld() != held || q.NumFreeSlots() != 0 {
			t.Fatalf("%d held: built %d, sent %d, %v, %d held then and room for %d", held, built, n, err, q.NumHeld(), q.NumFreeSlots())
		}
		offers := len(r.pmd.offers)
		if _, n, _ := send(r, q, 1); n != 0 || len(r.pmd.offers) != offers {
			t.Fatalf("%d held: sent %d more, in %d bursts", held, n, len(r.pmd.offers)-offers)
		}
		r.pmd.finish(depth)
		q.Reclaim(held, nil)
		if _, n, _ := send(r, q, depth); n != depth {
			t.Fatalf("%d had been held: sent %d", held, n)
		}
	}
}

// The driver may free all it had to take a batch. No more than those two are ever
// out: not when the callback sent the first of them, and not with a driver that
// takes whatever it is given.
func TestNoMoreThanTwiceTheDepthIsOut(t *testing.T) { eachSender(t, noMoreThanTwiceTheDepthIsOut) }

func noMoreThanTwiceTheDepthIsOut(t *testing.T, build func(testing.TB, int) *rig, send sender) {
	const depth = 8
	r, q := ringRig(t, build, whenShort, 6*depth, depth)
	send(r, q, depth)
	r.pmd.finish(depth)
	inner := 0
	n, _ := q.SendFunc(depth, func(i int, _ []byte) int {
		if i == 0 {
			_, inner, _ = send(r, q, depth)
			r.pmd.finish(depth)
		}
		return 60
	})
	if inner != depth || n != 0 || q.NumInFlight() != 2*depth || q.NumCompleted() != depth {
		t.Errorf("%d in the callback and %d after it, %d in flight, %d of them finished", inner, n, q.NumInFlight(), q.NumCompleted())
	}
	if _, n, _ := send(r, q, depth); n != depth || q.NumInFlight() != 2*depth {
		t.Errorf("then sent %d, %d in flight", n, q.NumInFlight())
	}

	r = build(t, 6*depth)
	r.pmd.compThresh = 1 << 20
	q = r.tx(t, poolA, 0, 6*depth, depth)
	sent := 0
	for range 10 {
		_, n, _ := send(r, q, depth-1)
		sent += n
	}
	if sent != 2*depth || q.NumInFlight() != 2*depth || q.NumFreeFrames() != 4*depth {
		t.Errorf("a driver that takes everything was given %d, %d in flight, %d free", sent, q.NumInFlight(), q.NumFreeFrames())
	}
}

// What a caller sends itself is cut to the room NumFreeSlots tells of, also when
// the driver would take more.
func TestTransmitKeepsToNumFreeSlots(t *testing.T) { eachWay(t, transmitKeepsToNumFreeSlots) }

func transmitKeepsToNumFreeSlots(t *testing.T, build func(testing.TB, int) *rig) {
	const depth = 8
	for _, offload := range []bool{false, true} {
		r := build(t, 4*depth)
		q := r.txOffload(t, poolA, 0, 2*depth, depth, offload, false)
		ds := strangers(r, q, 3+depth)
		q.Transmit(ds[:3])
		room, n := q.NumFreeSlots(), 0
		if offload {
			n, _ = q.TransmitOffload(ds[3:], make([]packetio.Offload, depth))
		} else {
			n = q.Transmit(ds[3:])
		}
		if room != depth-3 || n != room {
			t.Errorf("offload %v: room for %d, and sent %d", offload, room, n)
		}
	}
}
