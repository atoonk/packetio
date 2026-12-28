//go:build linux && cgo && dpdk && (amd64 || arm64)

package queue

import (
	"slices"
	"testing"
)

// A driver that can only be offered so many packets in a call gets a batch in several,
// and nothing else changes: all of it goes, in order, up to where the driver stops.
func TestBatchInSeveralCalls(t *testing.T) {
	const most = 128
	for name, send := range numbered {
		t.Run(name, func(t *testing.T) {
			for _, batch := range []int{127, 128, 129, 255, 256, 300, 512} {
				for _, room := range []int{0, 1, 127, 128, 129, 256, 299, 1 << 20} {
					r := newRigC(t, 1024)
					q := r.tx(t, poolA, 0, 1024, 512)
					q.cfg.Sender.(*fakeSender).c.Most(most)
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
					if slices.Max(calls) > most || q.NumInFlight() != want {
						t.Fatalf("batch %d, room %d: calls of %v, %d in flight", batch, room, calls, q.NumInFlight())
					}
					oneOwner(t, r, q)
				}
			}
		})
	}
}
