package queue

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/atoonk/packetio"
)

// Every two calls a program may make one after the other, on one transmit queue
// and on two, over every kind of driver. A few calls at random go before them, or
// most pairs would find nothing to work on. After each call all frames are looked up,
// and in the end a caller who tidies up must still be able to use every queue in
// every way: a queue that has lost nothing can have stopped all the same.
func TestEveryPairOfCallsGoesOn(t *testing.T) {
	if testStride == 2048 {
		t.Skip("how far apart the frames are makes no difference here, and one round is slow enough")
	}
	eachWay(t, everyPairOfCallsGoesOn)
}

func everyPairOfCallsGoesOn(t *testing.T, build func(testing.TB, int) *rig) {
	const depth = 32
	turns := rounds(30)
	calls := []struct {
		name string
		do   func(*mixedWorld, *logical)
	}{
		{"Fill", func(w *mixedWorld, _ *logical) {
			q := w.rx[w.rnd.Intn(2)]
			q.Fill(w.rnd.Intn(q.NumFreeFillSlots() + 1))
		}},
		{"Receive", (*mixedWorld).receive}, {"Transmit", (*mixedWorld).send}, {"SendFunc", (*mixedWorld).sendFunc},
		{"TransmitFrom", (*mixedWorld).transmitFrom},
		{"Alloc", (*mixedWorld).alloc}, {"Free and Recycle", (*mixedWorld).giveBack},
		{"Complete", (*mixedWorld).complete}, {"Reclaim", (*mixedWorld).reclaim},
	}
	var n mixedTally
	reached := map[string][4]int{} // frames of every sort that a pair had in all its runs
	for name, kind := range kinds {
		for _, rings := range []int{1, 3} {
			for _, other := range []int{0, 1} {
				for i, a := range calls {
					for j, b := range calls {
						cell := fmt.Sprintf("%s then %s, queue 0 and %d, %d rings that free %s", a.name, b.name, other, rings, name)
						rnd := rand.New(rand.NewSource(int64(((int(kind)*4+rings)*2+other)*64 + i*len(calls) + j)))
						// Either receive queue may feed both transmit queues.
						rxFrames := 32 + 32 + 2*rings*depth
						r := build(t, 2*rxFrames+2*rings*2*depth)
						w := newMixedWorld(t, rnd, r, rings, rxFrames, 2*depth, depth, &n,
							func() txRing { return txRing{depth, kind} })
						had, held := n, 0
						for turn := 0; turn < turns; turn++ {
							for range 3 {
								c := calls[rnd.Intn(len(calls))]
								w.op = fmt.Sprintf("%s, turn %d, %s before", cell, turn, c.name)
								c.do(w, w.tx[rnd.Intn(2)])
								w.look()
							}
							for _, l := range w.tx {
								for _, q := range l.qs {
									held += q.NumHeld()
								}
							}
							w.op = fmt.Sprintf("%s, turn %d, first", cell, turn)
							a.do(w, w.tx[0])
							w.look()
							w.op = fmt.Sprintf("%s, turn %d, second", cell, turn)
							b.do(w, w.tx[other])
							w.look()
							if rnd.Intn(2) == 0 {
								p := w.tx[rnd.Intn(2)].pmds[rnd.Intn(rings)]
								p.finish(rnd.Intn(depth))
							}
						}
						sorts := reached[a.name+" then "+b.name]
						for k, more := range [4]int{n.forwarded - had.forwarded, n.allocated - had.allocated,
							n.generated - had.generated, held} {
							sorts[k] += more
						}
						reached[a.name+" then "+b.name] = sorts
						w.op = cell + ", afterwards"
						w.goesOn(2 * depth)
						w.look()
					}
				}
			}
		}
	}
	if divisor > 1 {
		return // it takes all the turns for every pair to come across everything
	}
	for pair, sorts := range reached {
		if min(sorts[0], sorts[1], sorts[2], sorts[3]) == 0 {
			t.Errorf("%s: %d frames forwarded, %d allocated, %d of SendFunc and %d held: one of these was not tested",
				pair, sorts[0], sorts[1], sorts[2], sorts[3])
		}
	}
}

// goesOn has a caller who does all that the documentation asks for use every queue
// in every way, and fails if one of them does not get want packets through.
func (w *mixedWorld) goesOn(want int) {
	w.t.Helper()
	clear(w.lent) // these slices are used again now
	for a, d := range w.caller {
		delete(w.caller, a)
		w.home(d)
	}
	done := map[string]int{}
	ways := 0
	packet := make([]byte, 60)
	for turn := 0; turn < 200; turn++ {
		ways = 0
		for i, l := range w.tx {
			tidy := func() {
				for j, q := range l.qs {
					l.pmds[j].finish(1 << 20)
					back, _ := q.Reclaim(1<<20, nil)
					for _, d := range back {
						w.home(d)
					}
				}
			}
			send := func(way string, ds []packetio.Desc) {
				for k := range ds {
					ds[k].Len = 60
				}
				q := l.turn()
				n := q.Transmit(ds)
				l.took(q, n, 60*n)
				for _, d := range ds[n:] {
					w.home(d)
				}
				done[way] += n
				ways++
				tidy()
			}
			tidy()
			for j, q := range w.rx {
				q.Fill(q.NumFreeFillSlots())
				for k := 0; k < 8; k++ {
					w.rxPMD[j].deliver(packet)
				}
				send(fmt.Sprintf("forwarding from %d to %d", j, i), q.Receive(32))
			}
			for way, call := range map[string]func(q *Tx) (int, error){
				"SendFunc":     func(q *Tx) (int, error) { return q.SendFunc(8, sixty) },
				"TransmitFrom": func(q *Tx) (int, error) { return q.TransmitFrom(packet, some(8)) },
			} {
				q := l.turn()
				n, _ := call(q)
				l.took(q, n, 60*n)
				done[fmt.Sprintf("%s on %d", way, i)] += n
				ways++
				tidy()
			}
			send(fmt.Sprintf("AllocOwn and Transmit on %d", i), l.qs[l.next].AllocOwn(8))
			send(fmt.Sprintf("Alloc and Transmit on %d", i), l.qs[l.next].Alloc(8))
		}
		enough := len(done) == ways
		for _, n := range done {
			enough = enough && n >= want
		}
		if enough {
			return
		}
	}
	w.t.Fatalf("%s: stopped: %v", w.op, done)
}
