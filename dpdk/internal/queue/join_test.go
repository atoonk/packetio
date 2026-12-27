package queue

import (
	"math/rand"
	"testing"

	"github.com/atoonk/packetio"
)

// joinedRig is n queues of per frames each behind one TxQueue.
func joinedRig(t *testing.T, n, per, depth int) (*rig, []*Tx) {
	t.Helper()
	r := newRig(t, n*per+1) // the last frame is nobody's
	var qs []*Tx
	for i := 0; i < n; i++ {
		qs = append(qs, r.tx(t, poolA+uint64(i)<<16, i*per, per, depth))
	}
	Join(qs)
	return r, qs
}

// allHome checks that every queue has all of its own frames back, and no other.
func allHome(t *testing.T, qs []*Tx, per int) {
	t.Helper()
	for i, q := range qs {
		if q.PoolRejected() != 0 || q.NumFreeFrames() != per || q.NumInFlight() != 0 {
			t.Errorf("queue %d has %d of %d frames free, %d in flight and refused %d",
				i, q.NumFreeFrames(), per, q.NumInFlight(), q.PoolRejected())
		}
		for _, f := range q.pool.Pop(q.pool.Len(), nil) {
			if !q.Owns(f) {
				t.Errorf("queue %d has the frame at %#x, which is another's", i, f)
			}
		}
	}
}

// The driver takes part of a batch and the caller sends the rest again, which
// goes to the next queue. The frames have to come back to the first.
func TestRestOfABatchComesBackToItsOwnQueue(t *testing.T) {
	r, qs := joinedRig(t, 2, 32, 32)
	r.pmd.compThresh = 0
	descs := append([]packetio.Desc(nil), qs[0].Alloc(32)...)
	for i := range descs {
		descs[i].Len = 60
	}
	r.pmd.accept = 26
	n := qs[0].Transmit(descs)
	if n != 26 || qs[1].Transmit(descs[n:]) != 6 {
		t.Fatalf("the driver took %d", n)
	}
	r.pmd.completions()
	if n := qs[0].Complete(64) + qs[1].Complete(64); n != 32 {
		t.Errorf("%d frames completed, want 32", n)
	}
	allHome(t, qs, 32)
}

// A frame of none of the queues is held for the caller.
func TestJoinedQueuesHoldAStrangersFrame(t *testing.T) {
	r, qs := joinedRig(t, 2, 8, 8)
	r.pmd.compThresh = 0
	sent := packetio.Desc{Addr: uint64(16*r.l.FrameSize) + qs[1].dataStart, Len: 60}
	qs[1].Transmit([]packetio.Desc{sent})
	r.pmd.completions()
	if n := qs[1].Complete(8); n != 1 {
		t.Fatalf("%d completed", n)
	}
	if back, n := qs[1].Reclaim(8, nil); n != 1 || len(back) != 1 || back[0].Addr != sent.Addr {
		t.Errorf("got back %+v", back)
	}
	allHome(t, qs, 8)
}

// Whatever order batches are allocated, sent, sent again, freed and completed
// in, over queues dealt round-robin, every frame ends where it began.
func TestJoinedQueuesKeepTheirFrames(t *testing.T) {
	crossed := 0
	for seed := int64(1); seed <= 60; seed++ {
		rnd := rand.New(rand.NewSource(seed))
		n, per := 2+rnd.Intn(3), 1+rnd.Intn(40)
		r, qs := joinedRig(t, n, per, 32)
		r.pmd.watch = true
		var mine []packetio.Desc
		next := 0
		for step := 0; step < 400; step++ {
			switch rnd.Intn(4) {
			case 0:
				for _, d := range qs[next].Alloc(rnd.Intn(40)) {
					d.Len = 60
					mine = append(mine, d)
				}
			case 1, 2:
				batch := mine[:rnd.Intn(len(mine)+1)]
				r.pmd.accept = rnd.Intn(20)
				k := qs[next].Transmit(batch)
				for _, d := range batch[:k] {
					if !qs[next].Owns(d.Addr) {
						crossed++
					}
				}
				mine = append([]packetio.Desc(nil), mine[k:]...)
				next = (next + 1) % n
			case 3:
				r.pmd.compThresh = rnd.Intn(20)
				qs[rnd.Intn(n)].Complete(rnd.Intn(40))
			}
			total := len(mine)
			for _, q := range qs {
				total += q.NumFreeFrames() + q.NumInFlight()
			}
			if total != n*per {
				t.Fatalf("seed %d, step %d: %d frames of %d", seed, step, total, n*per)
			}
		}
		for _, d := range mine {
			for _, q := range qs {
				if q.Owns(d.Addr) {
					q.Free([]packetio.Desc{d})
				}
			}
		}
		r.pmd.compThresh = 0
		r.pmd.completions()
		for _, q := range qs {
			q.Complete(1 << 10)
		}
		allHome(t, qs, per)
		if r.pmd.fault != nil {
			t.Error(r.pmd.fault)
		}
		if t.Failed() {
			t.Fatalf("seed %d", seed)
		}
	}
	if crossed < 1000 {
		t.Errorf("only %d frames went out by another queue", crossed)
	}
}
