package queue

import (
	"fmt"
	"testing"

	"github.com/atoonk/packetio"
)

// A queue can account for every frame and still have stopped for good. These tests
// are about going on.

var kinds = map[string]freeing{"on request": onRequest, "when low": whenLow, "when short": whenShort}

// ringRig is a transmit queue over a driver of one kind.
func ringRig(t *testing.T, build func(testing.TB, int) *rig, kind freeing, frames, depth int) (*rig, *Tx) {
	r := build(t, 2*frames)
	q := r.tx(t, poolA, 0, frames, depth)
	r.pmd.ring = txRing{depth, kind}
	return r, q
}

// eachWay runs a test with queues that are Go only, and with those that use C.
func eachWay(t *testing.T, test func(t *testing.T, build func(testing.TB, int) *rig)) {
	for name, build := range rigs {
		t.Run(name, func(t *testing.T) { test(t, build) })
	}
}

func lens(ds []packetio.Desc) []packetio.Desc {
	for i := range ds {
		ds[i].Len = 60
	}
	return ds
}

// The least share a transmit queue gets keeps it sending, whichever way the driver
// frees, for a caller that asks how much room there is and for one that does not,
// with Transmit, SendFunc and TransmitFrom.
func TestAFullRingGoesOn(t *testing.T) { eachWay(t, aFullRingGoesOn) }

func aFullRingGoesOn(t *testing.T, build func(testing.TB, int) *rig) {
	for name, kind := range kinds {
		for _, depth := range []int{1, 8, 64, 256} {
			for way := range 6 {
				gated, own := way&1 != 0, []string{"", "SendFunc", "TransmitFrom"}[way/2]
				for _, wire := range []int{1, 1 << 20} { // slow, and at once
					if kind == whenLow && depth < 64 {
						continue // needs the 32 descriptors it frees at
					}
					r, q := ringRig(t, build, kind, depth+min(depth, 64), depth)
					sent, idle := 0, 0
					for sent < 20*depth {
						q.Complete(1 << 20)
						want := 32
						if gated {
							want = min(want, q.NumFreeSlots())
						}
						var n int
						if want > 0 && own != "" {
							_, n, _ = senders[own](r, q, want)
						} else if want > 0 {
							ds := lens(q.AllocOwn(want))
							n = q.Transmit(ds)
							q.Free(ds[n:])
						}
						r.pmd.finish(wire)
						sent += n
						if idle++; n > 0 {
							idle = 0
						}
						if idle > 2*depth+2 {
							t.Fatalf("%s, depth %d, gated %v, %s, %d finish a turn: stopped after %d packets with %d in flight",
								name, depth, gated, own, wire, sent, q.NumInFlight())
						}
					}
					if q.Dead() != nil {
						t.Fatal(q.Dead())
					}
				}
			}
		}
	}
}

// The packet offered on a full ring can bring the whole ring back and be finished
// too, before anybody looks. Then there is one frame more than the depth, and
// Complete holds them all when they are another queue's.
func TestOneMoreThanTheDepth(t *testing.T) { eachWay(t, oneMoreThanTheDepth) }

func oneMoreThanTheDepth(t *testing.T, build func(testing.TB, int) *rig) {
	const depth = 8
	r, q := ringRig(t, build, onRequest, 2*depth, depth)
	var strangers []packetio.Desc
	for i := 0; i < depth+2; i++ {
		strangers = append(strangers, packetio.Desc{Addr: uint64((2*depth+i)*r.l.Stride) + q.dataStart, Len: 60})
	}
	if n := q.Transmit(strangers[:depth]); n != depth || q.NumFreeSlots() != 1 {
		t.Fatalf("sent %d, and there is room for %d", n, q.NumFreeSlots())
	}
	r.pmd.finish(depth)
	if n := q.Transmit(strangers[depth:]); n != 1 {
		t.Fatalf("the full ring took %d", n)
	}
	offers := len(r.pmd.offers)
	if n := q.Transmit(strangers[depth+1:]); n != 0 || q.NumFreeSlots() != 0 || len(r.pmd.offers) != offers {
		t.Fatalf("sent %d with one too many out already", n)
	}
	r.pmd.finish(1)
	r.pmd.drop(1)
	if n := q.Complete(1 << 20); n != depth+1 || q.NumHeld() != depth+1 || q.NumInFlight() != depth+1 || q.Dead() != nil {
		t.Fatalf("completed %d, holds %d of %d, %v", n, q.NumHeld(), q.NumInFlight(), q.Dead())
	}
	if n := q.Transmit(strangers[depth+1:]); n != 0 || len(r.pmd.offers) != offers {
		t.Fatalf("sent %d although all it has to do is to be asked for its frames", n)
	}
	back, n := q.Reclaim(1<<20, nil)
	if n != depth+1 || len(back) != depth+1 || q.NumInFlight() != 0 || q.NumFreeSlots() != depth {
		t.Fatalf("got %d back of %d, %d in flight, room for %d", len(back), n, q.NumInFlight(), q.NumFreeSlots())
	}
	for i, d := range back {
		if d.Addr != strangers[i].Addr {
			t.Errorf("frame %d came back as %#x, and %#x was sent", i, d.Addr, strangers[i].Addr)
		}
	}
}

// A driver that refuses is asked once a turn, with one packet, for as long as it
// takes.
func TestADriverThatRefusesIsAskedOnce(t *testing.T) { eachWay(t, aDriverThatRefusesIsAskedOnce) }

func aDriverThatRefusesIsAskedOnce(t *testing.T, build func(testing.TB, int) *rig) {
	const depth = 8
	r, q := ringRig(t, build, whenShort, 2*depth, depth)
	turn := func() int {
		q.Complete(1 << 20)
		ds := lens(q.AllocOwn(4))
		n := q.Transmit(ds)
		q.Free(ds[n:])
		return n
	}
	for turn() > 0 {
	}
	full := q.Stats.RingFull.Load()
	r.pmd.offers = nil
	for i := 0; i < 1000; i++ {
		if n := turn(); n != 0 || q.NumInFlight() != depth || q.NumFreeFrames() != depth {
			t.Fatalf("turn %d: sent %d, %d in flight, %d free", i, n, q.NumInFlight(), q.NumFreeFrames())
		}
	}
	if len(r.pmd.offers) != 1000 {
		t.Errorf("the driver was asked %d times in 1000 turns", len(r.pmd.offers))
	}
	for _, n := range r.pmd.offers {
		if n != 1 {
			t.Fatalf("it was offered %d packets", n)
		}
	}
	if n := q.Stats.RingFull.Load() - full; n != 1000 {
		t.Errorf("the ring was counted full %d times", n)
	}
	batches := q.Stats.Batches.Load()
	r.pmd.finish(depth)
	sent := 0
	for i := 0; i < 100; i++ {
		sent += turn()
		r.pmd.finish(depth)
	}
	if sent < 100 {
		t.Errorf("%d packets in 100 turns once the driver was willing", sent)
	}
	if got := q.Stats.Batches.Load() - batches; got != 100 {
		t.Errorf("%d batches", got)
	}
}

// With frames to be had without the driver, the driver is not asked.
func TestNoOfferWhileFramesWait(t *testing.T) { eachWay(t, noOfferWhileFramesWait) }

func noOfferWhileFramesWait(t *testing.T, build func(testing.TB, int) *rig) {
	const depth = 8
	r, q := ringRig(t, build, whenShort, 2*depth, depth)
	stranger := packetio.Desc{Addr: uint64(2*depth*r.l.Stride) + q.dataStart, Len: 60}
	q.Transmit([]packetio.Desc{stranger})
	q.Transmit(lens(q.AllocOwn(depth)))
	if q.NumInFlight() != depth || q.NumFreeSlots() != 1 {
		t.Fatalf("%d in flight and room for %d", q.NumInFlight(), q.NumFreeSlots())
	}
	offers := len(r.pmd.offers)
	r.pmd.finish(1)
	r.pmd.drop(1)
	for _, where := range []string{"returned", "held"} {
		if n := q.NumFreeSlots(); n != 0 {
			t.Errorf("room for %d with a frame %s", n, where)
		}
		if ds := q.Alloc(1); len(ds) != 0 {
			t.Errorf("allocated with a frame %s", where)
		}
		q.Complete(1)
	}
	if len(r.pmd.offers) != offers {
		t.Error("the driver was offered a packet")
	}
	if _, n := q.Reclaim(1, nil); n != 1 || q.NumFreeSlots() != 1 {
		t.Errorf("%d back, and room for %d", n, q.NumFreeSlots())
	}
}

// forward receives on one queue and sends without a copy on rings in turn, until
// it has sent want packets or nothing more happens. It returns how many it sent.
func forward(t *testing.T, build func(testing.TB, int) *rig, kind freeing, rings, depth, rxDepth, bulk, share, want int, ahead ...bool) int {
	t.Helper()
	r := build(t, share+rings)
	pmd := r.pmd
	rx := r.rxSupply(t, poolB, 0, share, rxDepth, 1<<15)
	pmd.returned[poolB] = rx.cfg.Returned
	pmd.depth, pmd.bulk = rxDepth, bulk
	pmd.returned[poolB] = mustRing(t, 1<<15)
	rx.cfg.Returned = pmd.returned[poolB]
	var txs []*Tx
	var pmds []*fakePMD
	for i := 0; i < rings; i++ {
		p := newFakePMD(r.region, r.regionVA, r.l)
		p.ring = txRing{depth, kind}
		back := mustRing(t, 1<<15)
		pool := poolA + uint64(i+1)<<20
		p.returned[pool] = back
		var sender DescSender
		if r.sender != nil {
			r.pmd = p
			sender = r.sender(r, pool)
		}
		q, err := NewTx(Config{Region: r.region, RegionVA: r.regionVA, Layout: r.l, PoolVA: pool,
			FirstFrame: share + i, Frames: 1, Depth: depth, Returned: back, PMD: p, Sender: sender})
		if err != nil {
			t.Fatal(err)
		}
		txs, pmds = append(txs, q), append(pmds, p)
	}
	rx.Fill(rx.NumFreeFillSlots())
	if !pmd.post() || len(pmd.held) != rxDepth {
		t.Fatalf("%d frames do not fill a ring of %d", share, rxDepth)
	}
	pmd.ahead = len(ahead) > 0
	packet := make([]byte, 60)
	sent := 0
	var back []packetio.Desc
	for at, idle := 0, 0; sent < want && idle < 100*rings; at = (at + 1) % rings {
		for len(pmd.pending) < 64 {
			pmd.deliver(packet)
		}
		ds := rx.Receive(32)
		n := txs[at].Transmit(ds)
		rx.Recycle(ds[n:])
		for i, q := range txs {
			pmds[i].finish(1 << 20)
			back, _ = q.Reclaim(1<<20, back[:0])
			rx.Recycle(back)
		}
		rx.Fill(rx.NumFreeFillSlots())
		sent += n
		if idle++; n > 0 {
			idle = 0
		}
	}
	if sent >= want {
		return want
	}
	return sent
}

// forwardingShare is what shareFrames in package dpdk gives a receive queue.
func forwardingShare(rings, depth, rxDepth int) int {
	return max(2*rxDepth, rxDepth+min(rxDepth, 64)+rings*depth)
}

// One receive queue of several has all the traffic, and what it receives goes out
// again without a copy. Its own share has to be enough, as every other queue's
// frames are out of reach.
func TestOneBusyReceiveQueueGoesOn(t *testing.T) { eachWay(t, oneBusyReceiveQueueGoesOn) }

func oneBusyReceiveQueueGoesOn(t *testing.T, build func(testing.TB, int) *rig) {
	for name, kind := range kinds {
		for _, c := range []struct{ rings, depth, rxDepth int }{
			{1, 1024, 256}, {1, 1024, 1024}, {2, 1024, 256}, {4, 1024, 256}, {4, 256, 1024}, {8, 256, 32}, {1, 64, 4096},
		} {
			for _, bulk := range []int{1, 32, 0} {
				want := 5 * c.rings * c.depth
				share := forwardingShare(c.rings, c.depth, c.rxDepth)
				if n := forward(t, build, kind, c.rings, c.depth, c.rxDepth, min(bulk, c.rxDepth), share, want); n != want {
					t.Errorf("%s, %d rings of %d, a receive queue of %d with %d frames, %d buffers at a time: stopped after %d packets",
						name, c.rings, c.depth, c.rxDepth, share, bulk, n)
				}
			}
		}
	}
}

// The test above can fail. 853 frames is what a queue of 256 got beside another one
// and a transmit ring of 1024 when shares only counted its own depth.
func TestTooFewFramesToForwardStop(t *testing.T) { eachWay(t, tooFewFramesToForwardStop) }

func tooFewFramesToForwardStop(t *testing.T, build func(testing.TB, int) *rig) {
	for _, kind := range []freeing{whenLow, whenShort} {
		if n := forward(t, build, kind, 1, 1024, 256, 32, 853, 20480); n > 1024 {
			t.Errorf("%v: 853 frames were enough for %d packets", kind, n)
		}
	}
	// And this driver needs the last of the 64 to spare: it replaces a buffer
	// before it gives out the packet in it, and gets 64 new ones at a time.
	const depth, rxDepth = 256, 256
	share := rxDepth + 64 + depth
	if n := forward(t, build, whenShort, 1, depth, rxDepth, 64, share, 5120, true); n != 5120 {
		t.Errorf("%d frames: stopped after %d", share, n)
	}
	if n := forward(t, build, whenShort, 1, depth, rxDepth, 64, share-1, 5120, true); n == 5120 {
		t.Errorf("%d frames were enough: the test does not reach the worst case", share-1)
	}
}

// Five receive and five transmit queues of 1024 had 3276 frames each up to v0.1.17.
// That is enough for a program that feeds two of them from one receive queue, and
// the 2112 it takes to feed one are not.
func TestAReceiveQueueThatFeedsTwo(t *testing.T) { eachWay(t, aReceiveQueueThatFeedsTwo) }

func aReceiveQueueThatFeedsTwo(t *testing.T, build func(testing.TB, int) *rig) {
	const rings, depth, rxDepth, want = 2, 1024, 1024, 30000
	for name, kind := range kinds {
		if n := forward(t, build, kind, rings, depth, rxDepth, 32, 3276, want); n != want {
			t.Errorf("%s: stopped after %d packets", name, n)
		}
	}
	if n := forward(t, build, whenShort, rings, depth, rxDepth, 32, 2112, want); n == want {
		t.Error("2112 frames were enough, so this tests nothing")
	}
}

// A driver that has handed out its whole ring wants all of it back at once. A
// program that kept everything and then lets go gets packets again.
func TestReceiveGoesOnAfterRunningDry(t *testing.T) { eachWay(t, receiveGoesOnAfterRunningDry) }

func receiveGoesOnAfterRunningDry(t *testing.T, build func(testing.TB, int) *rig) {
	const depth, share = 256, 320
	r := build(t, share)
	rx := r.rx(t, poolB, 0, share, depth)
	r.pmd.depth, r.pmd.bulk = depth, 0
	packet := make([]byte, 60)
	for round := 0; round < 20; round++ {
		var kept []packetio.Desc
		for i := 0; i < 100; i++ {
			rx.Fill(rx.NumFreeFillSlots())
			for len(r.pmd.pending) < 64 {
				r.pmd.deliver(packet)
			}
			kept = append(kept, rx.Receive(32)...)
		}
		if len(kept) < depth || r.pmd.noBuf == 0 {
			t.Fatalf("round %d: received %d, and the driver ran dry %d times", round, len(kept), r.pmd.noBuf)
		}
		rx.Recycle(kept)
	}
}

func (k freeing) String() string {
	return fmt.Sprint([]string{"on request", "when low", "when short"}[k])
}
