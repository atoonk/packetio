//go:build linux && cgo && dpdk && (amd64 || arm64)

package queue

import (
	"errors"
	"sync/atomic"
	"testing"

	"github.com/atoonk/packetio"
)

// Until Transmit is called a queue has sent only its own frames, so the driver can free
// no others. One that is another queue's ends this queue, wherever it comes and whichever
// call finds it. That queue may have the frame on its free list, or its receiver may have
// it, so it is given to nobody. After Transmit it may be one the caller sent here.
func TestAnotherQueuesFrameEndsAQueueThatSentOnlyItsOwn(t *testing.T) {
	const own, back = 32, 8
	mem := make([]byte, 60)
	calls := map[string]func(q *Tx) int{
		"Complete":                 func(q *Tx) int { q.Complete(back); return 0 },
		"SendFunc":                 func(q *Tx) int { n, _ := q.SendFunc(1, sixty); return n },
		"TransmitFrom":             func(q *Tx) int { n, _ := q.TransmitFrom(mem, some(back)); return n },
		"TransmitFrom with fewer":  func(q *Tx) int { n, _ := q.TransmitFrom(mem, some(3)); return n },
		"TransmitFrom, bad first":  func(q *Tx) int { n, _ := q.TransmitFrom(mem, make([]packetio.Desc, 3)); return n },
		"TransmitFrom without mem": func(q *Tx) int { n, _ := q.TransmitFrom(nil, some(3)); return n },
		"Reclaim": func(q *Tx) int {
			out, _ := q.Reclaim(back, nil)
			for _, d := range out {
				if !q.Owns(d.Addr) {
					return 1
				}
			}
			return 0
		},
	}
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		for name, call := range calls {
			for _, how := range []string{"alone", "joined", "with a frame lent", "after Transmit"} {
				for at := range back {
					r := build(t, 2*own)
					q, other := r.tx(t, poolA, own, own, 16), r.tx(t, poolB, 0, own, 16)
					if how == "joined" {
						Join([]*Tx{q, other})
					}
					if how == "with a frame lent" && len(q.Alloc(1)) != 1 {
						t.Fatal("no frame")
					}
					if n, err := q.TransmitFrom(mem, some(back)); n != back || err != nil {
						t.Fatal(n, err)
					}
					if how == "after Transmit" { // a frame of the other queue
						ds := other.Alloc(1)
						ds[0].Len = 60
						if q.Transmit(ds) != 1 {
							t.Fatal("not sent")
						}
						r.pmd.holding = r.pmd.holding[:back]
					}
					free := other.NumFreeFrames()
					for i, va := range r.pmd.holding {
						if i == at {
							va = r.regionVA + 64 + uint64((own-1)*r.l.Stride) // the frame that Alloc gives last
							if how == "after Transmit" {
								va -= uint64((own - 1) * r.l.Stride)
							}
						}
						q.cfg.Returned.PushOne(va)
					}
					r.pmd.holding = nil
					n := call(q)
					if how == "after Transmit" {
						if q.Dead() != nil {
							t.Fatalf("%s %s: %v", name, how, q.Dead())
						}
						continue
					}
					if !errors.Is(q.Dead(), packetio.ErrQueueFailed) || n != 0 || len(r.pmd.holding) != 0 ||
						q.Stats.Foreign.Load() != 1 || q.NumHeld() != 0 || other.NumFreeFrames() != free || other.PoolRejected() != 0 || q.NumInFlight() < 1 {
						t.Fatalf("%s, %s, at %d: %v; %d sent, %d held, and the other queue has %d free frames of %d",
							name, how, at, q.Dead(), n, q.NumHeld(), other.NumFreeFrames(), free)
					}
				}
			}
		}
	})
}

// Completed only goes up, for whoever reads it while the queue works.
func TestCompletedNeverGoesDown(t *testing.T) {
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		r := build(t, 32)
		q := r.tx(t, poolA, 0, 32, 16)
		r.pmd.compThresh = 1
		q.Alloc(1) // the pool then takes frames back one at a time
		var stop atomic.Bool
		down := make(chan [2]uint64, 1)
		go func() {
			defer close(down)
			for was := uint64(0); !stop.Load(); {
				now := q.Stats.Completed.Load()
				if now < was {
					down <- [2]uint64{was, now}
					return
				}
				was = now
			}
		}()
		mem := make([]byte, 60)
		for i := 0; i < 200000 && len(down) == 0; i++ {
			q.TransmitFrom(mem, some(1+7*(i%2)))
		}
		stop.Store(true)
		if d, bad := <-down; bad {
			t.Errorf("Completed was %d and then %d", d[0], d[1])
		}
		if q.Dead() != nil || q.Stats.Completed.Load() < 800000 {
			t.Error(q.Dead(), q.Stats.Completed.Load())
		}
	})
}
