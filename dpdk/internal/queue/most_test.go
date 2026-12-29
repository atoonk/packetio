//go:build linux && cgo && dpdk && (amd64 || arm64)

package queue

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/internal/pool"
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
					took := 0 // calls of which the driver took something
					var got []uint64
					r.pmd.adverse = func(mbufs []uint64) int {
						calls = append(calls, len(mbufs))
						n := min(len(mbufs), room-len(got))
						for _, va := range mbufs[:n] {
							got = append(got, r.pmd.number(va))
						}
						r.pmd.holding = append(r.pmd.holding, mbufs[:n]...)
						if n > 0 {
							took++
						}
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

// If more has been freed after one of these calls than was out, that is found before the next,
// which could make the number a possible one again.
func TestTooManyFreesBetweenTheCalls(t *testing.T) {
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

// Frame A was sent and came back, and is now in the last of the calls that one batch takes.
// The driver frees it a second time during the first call, when it does not have it. The
// numbers are right, so only the checked build can see it, and only before that last call.
func TestCheckedBuildLooksBetweenTheCalls(t *testing.T) {
	if !pool.Checked() {
		t.Skip("only the checked build looks for this")
	}
	const most, batch = 4, 5
	for name, send := range map[string]func(q *Tx, a, others []packetio.Desc) (int, error){
		"Transmit": func(q *Tx, a, others []packetio.Desc) (int, error) {
			return q.Transmit(append(others, a...)), q.Dead()
		},
		"TransmitOffload": func(q *Tx, a, others []packetio.Desc) (int, error) {
			return q.TransmitOffload(append(others, a...), make([]packetio.Offload, batch))
		},
		"SendFunc": func(q *Tx, a, others []packetio.Desc) (int, error) {
			q.Free(others)
			q.Free(a)
			return q.SendFunc(batch, sixty)
		},
		"TransmitFrom": func(q *Tx, a, others []packetio.Desc) (int, error) {
			q.Free(others)
			q.Free(a)
			return q.TransmitFrom(make([]byte, 60), some(batch))
		},
	} {
		for _, stale := range []bool{false, true} { // otherwise A comes back once it was sent
			t.Run(fmt.Sprintf("%s, freed too early %v", name, stale), func(t *testing.T) {
				eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
					r := build(t, 64)
					q := r.tx(t, poolA, 0, 64, 32)
					offerAtMost(q, most)
					others := lens(slices.Clone(q.Alloc(batch - 1)))
					var a uint64
					r.pmd.adverse = func(m []uint64) int { a = m[0]; r.pmd.free(a); return 1 }
					if n := q.Transmit(lens(q.Alloc(1))); n != 1 {
						t.Fatal(n)
					}
					back, _ := q.Reclaim(1, nil)
					if len(back) != 1 {
						t.Fatal(back)
					}
					calls := 0
					r.pmd.adverse = func(m []uint64) int {
						calls++
						if had := slices.Contains(m, a); had != (calls == 2) {
							t.Fatalf("call %d has the frame: %v", calls, had)
						}
						if stale == (calls == 1) {
							r.pmd.free(a)
						}
						return len(m)
					}
					n, err := send(q, lens(back), others)
					if !stale {
						if n != batch || err != nil || calls != 2 || q.Complete(batch) != 1 || q.Dead() != nil {
							t.Errorf("%d sent in %d calls, %v, then %v", n, calls, err, q.Dead())
						}
						return
					}
					want := most
					if strings.HasPrefix(name, "Transmit") && name != "TransmitFrom" {
						want = batch // none of them is the caller's any more
					}
					if n != want || calls != 1 || !errors.Is(err, packetio.ErrQueueFailed) || q.Stats.Packets.Load() != 1+most {
						t.Errorf("%d sent in %d calls, %d counted, %v", n, calls, q.Stats.Packets.Load(), err)
					}
					if back, _ := q.Reclaim(8, nil); len(back) != 0 {
						t.Errorf("%d came back", len(back))
					}
				})
			})
		}
	}
}

// What went before the call with the impossible count is known, and the error is about what the
// driver was offered in that call.
func TestWhatIsKnownAfterAnImpossibleCount(t *testing.T) {
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		for _, c := range []struct{ most, wrong, offered int }{{0, 1, 16}, {5, 1, 5}, {5, 3, 5}, {5, 4, 1}} {
			for name, send := range numbered {
				t.Run(fmt.Sprintf("%d a call, call %d/%s", c.most, c.wrong, name), func(t *testing.T) {
					r := build(t, 64)
					q := r.tx(t, poolA, 0, 64, 64)
					if c.most > 0 {
						offerAtMost(q, c.most)
					}
					calls := 0
					r.pmd.adverse = func(m []uint64) int {
						if calls++; calls == c.wrong {
							return len(m) + 1
						}
						return len(m)
					}
					n, err := send(r, q, make([]uint64, 16))
					failed(t, r, q, 0, n, c.most*(c.wrong-1), err, fmt.Sprintf("took more packets than the %d it was offered", c.offered))
				})
			}
		}
	})
}
