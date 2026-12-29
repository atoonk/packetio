//go:build linux && cgo && dpdk && (amd64 || arm64)

package queue

import (
	"errors"
	"slices"
	"testing"

	"github.com/atoonk/packetio"
)

// A driver that can only be offered so many packets in a call gets a batch in several,
// and nothing else changes: all of it goes, in order, up to where the driver stops.
func TestBatchInSeveralCalls(t *testing.T) { eachWay(t, batchInSeveralCalls) }

func batchInSeveralCalls(t *testing.T, build func(testing.TB, int) *rig) {
	const most = 128
	for name, send := range numbered {
		t.Run(name, func(t *testing.T) {
			for _, batch := range []int{127, 128, 129, 255, 256, 300, 512} {
				for _, room := range []int{0, 1, 127, 128, 129, 256, 299, 1 << 20} {
					r := build(t, 1024)
					q := r.tx(t, poolA, 0, 1024, 512)
					offerAtMost(q, most)
					var calls []int
					var got []uint64
					r.pmd.adverse = func(mbufs []uint64) int {
						calls = append(calls, len(mbufs))
						n := min(len(mbufs), room-len(got))
						for _, va := range mbufs[:n] {
							got = append(got, r.pmd.number(va))
						}
						r.pmd.holding = append(r.pmd.holding, mbufs[:n]...)
						return n
					}
					nums := make([]uint64, batch)
					for i := range nums {
						nums[i] = uint64(i)
					}
					want := min(batch, room)
					if n, err := send(r, q, nums); n != want || !slices.Equal(got, nums[:want]) || err != nil {
						t.Fatalf("batch %d, room %d: sent %d, %v", batch, room, n, err)
					}
					took := (want + most - 1) / most // calls of which the driver took something
					if n := q.Stats.Batches.Load(); n != uint64(took) {
						t.Fatalf("batch %d, room %d: %d batches in calls of %v, want %d", batch, room, n, calls, took)
					}
					if slices.Max(calls) > most || q.NumInFlight() != want {
						t.Fatalf("batch %d, room %d: calls of %v, %d in flight", batch, room, calls, q.NumInFlight())
					}
					oneOwner(t, r, q)
				}
			}
		})
	}
}

func offerAtMost(q *Tx, most int) {
	q.cfg.Most = most
	if s, ok := q.cfg.Sender.(*fakeSender); ok {
		s.c.Most(most)
	}
}

// A frame that is freed twice in one of these calls is found before the next, which could
// make the number a possible one again.
func TestTheNextCallHidesNothing(t *testing.T) {
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		for name, send := range numbered {
			t.Run(name, func(t *testing.T) {
				r := build(t, 64)
				q := r.tx(t, poolA, 0, 64, 64)
				offerAtMost(q, 4)
				// Eight come back before the batch, and TransmitFrom takes them in C.
				r.pmd.adverse = func(m []uint64) int {
					for _, va := range m {
						r.pmd.free(va)
					}
					return len(m)
				}
				send(r, q, make([]uint64, 8))
				calls := 0
				r.pmd.adverse = func(m []uint64) int {
					if calls++; calls == 2 {
						for _, va := range m {
							r.pmd.free(va)
						}
						for range 5 { // four of the first call are still out
							r.pmd.free(m[0])
						}
					}
					return len(m)
				}
				n, err := send(r, q, make([]uint64, 16))
				want := 8
				if name == "Transmit" {
					want = 16 // none of them is the caller's any more
				}
				if n != want || !errors.Is(err, packetio.ErrQueueFailed) || calls != 2 || q.Stats.Packets.Load() != 8+8 {
					t.Errorf("sent %d, counted %d, in %d calls, %v", n, q.Stats.Packets.Load(), calls, err)
				}
			})
		}
	})
}
