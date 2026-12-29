package queue

import (
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk/internal/count"
	"github.com/atoonk/packetio/dpdk/internal/mbuf"
	"github.com/atoonk/packetio/internal/pool"
)

// census counts every frame of a rig with a transmit queue on frames [0, 64) and, if rx is
// not nil, a receive queue on [64, 128). Each has to be in exactly one place: free, held for
// Reclaim, in the supply, with the caller, or out. Those that are out, with the driver or
// back from it but not taken yet, are only a number, and it has to be the right one. None of
// what an adverse driver has may be in any of the other places.
func census(t *testing.T, r *rig, q *Tx, rx *Rx, caller []packetio.Desc) {
	t.Helper()
	at := map[uint64]string{}
	put := func(place string, frame uint64) {
		if at[frame] != "" {
			t.Fatalf("the frame at %#x is in two places: %s and %s", frame, at[frame], place)
		}
		at[frame] = place
	}
	list := func(b *base, place string) {
		for _, f := range b.pool.Top(b.pool.Len()) {
			put(place, f)
		}
	}
	list(&q.base, "free")
	q.held.All(func(f uint64) bool { put("held", f); return true })
	for _, d := range caller {
		put("the caller's", r.frameOf(d.Addr))
	}
	all, out := 64, int(q.Stats.InFlight.Load())
	if rx != nil {
		list(&rx.base, "free to receive")
		for _, va := range rx.cfg.Supply.peek() {
			put("the supply", r.frameOf(va-r.regionVA))
		}
		all, out = 128, out+rx.NumOutstanding()-rx.cfg.Supply.Len()
	}
	// Last, when all the other places are known.
	for va := range r.pmd.has {
		put("the driver", r.frameOf(va-r.regionVA))
		delete(at, r.frameOf(va-r.regionVA)) // it is among those that are counted
	}
	if len(at)+out != all {
		t.Fatalf("%d frames found and %d counted as out, of %d", len(at), out, all)
	}
}

// received is n frames that the caller got from a receive queue, without packets.
func received(t *testing.T, r *rig, rx *Rx, n int) []packetio.Desc {
	t.Helper()
	rx.Fill(rx.NumFreeFillSlots())
	for range n {
		r.pmd.deliver(make([]byte, 60))
	}
	got := slices.Clone(rx.Receive(n))
	if len(got) != n {
		t.Fatalf("received %d", len(got))
	}
	return got
}

// Once a queue has failed it takes nothing off the returned ring, whatever is called, and
// what was held for Reclaim before still comes home.
func TestAfterAFailure(t *testing.T) {
	for name, wrong := range map[string]func(p *fakePMD, m []uint64) int{
		"mixed":    func(p *fakePMD, m []uint64) int { m[4], m[5] = m[5], m[4]; return 5 },
		"freed":    func(p *fakePMD, m []uint64) int { p.free(m[5]); return 5 },
		"too many": func(p *fakePMD, m []uint64) int { return len(m) + 1 },
		"excess": func(p *fakePMD, m []uint64) int {
			for range 30 {
				p.free(m[7])
			}
			return 5
		},
	} {
		for _, borrowed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, borrowed %v", name, borrowed), func(t *testing.T) {
				eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
					r := build(t, 128)
					rx := r.rx(t, poolB, 64, 64, 64)
					q := r.tx(t, poolA, 0, 64, 32)
					take := func(n int) []packetio.Desc {
						if borrowed {
							return received(t, r, rx, n)
						}
						return lens(slices.Clone(q.Alloc(n)))
					}
					q.cfg.PMD = r.pmd
					var has []uint64
					r.pmd.adverse = func(m []uint64) int { has = append(has, m...); return len(m) }
					first := take(8)
					if q.Transmit(first) != 8 {
						t.Fatal("not sent")
					}
					held := 0
					if borrowed { // three wait for Reclaim, and one comes back but is not collected
						for _, va := range has[:3] {
							r.pmd.free(va)
						}
						if q.Complete(8) != 3 || q.NumHeld() != 3 {
							t.Fatal(q.NumHeld())
						}
						held = 3
						r.pmd.free(has[3])
					}
					ds := take(16)
					out := q.NumInFlight() - held
					r.pmd.adverse = func(m []uint64) int { return wrong(r.pmd, m) }
					if n := q.Transmit(ds); n != 16 || !errors.Is(q.Dead(), packetio.ErrQueueFailed) {
						t.Fatalf("%d are gone, and the queue says %v", n, q.Dead())
					}
					var mine []packetio.Desc
					check := func(what string, n int) {
						t.Helper()
						if n != 0 {
							t.Errorf("%s: %d", what, n)
						}
						if q.NumInFlight()-q.NumHeld() != out+16 {
							t.Errorf("%s: %d in flight, want %d", what, q.NumInFlight(), out+16)
						}
						census(t, r, q, rx, mine)
					}
					r.pmd.adverse = func([]uint64) int { t.Error("the driver was called"); return 0 }
					everything := func() {
						t.Helper()
						check("NumCompleted", q.NumCompleted())
						check("NumFreeSlots", q.NumFreeSlots())
						check("Complete", q.Complete(1<<20))
						check("Alloc", len(q.Alloc(4)))
						check("AllocOwn", len(q.AllocOwn(4)))
						more := rx.Receive(0)
						check("Transmit", q.Transmit(append(more, packetio.Desc{Addr: uint64(r.l.DataStart()), Len: 60})))
						n, err := q.TransmitOffload(ds[:1], make([]packetio.Offload, 1))
						check("TransmitOffload", n)
						if err != q.Dead() {
							t.Errorf("TransmitOffload: %v", err)
						}
						n, err = q.SendFunc(4, func(int, []byte) int { t.Error("built"); return 60 })
						check("SendFunc", n)
						if err != q.Dead() {
							t.Errorf("SendFunc: %v", err)
						}
						n, err = q.TransmitFrom(make([]byte, 60), []packetio.Desc{{Len: 60}})
						check("TransmitFrom", n)
						if err != q.Dead() {
							t.Errorf("TransmitFrom: %v", err)
						}
					}
					everything()
					for _, va := range has[held:] { // the driver goes on, and nobody looks
						if va != 0 {
							r.pmd.free(va)
						}
					}
					everything()
					back, n := q.Reclaim(1<<20, nil)
					mine = append(mine, back...)
					if n != held || len(back) != held {
						t.Errorf("Reclaim gave %d, want the %d that were held", n, held)
					}
					check("Reclaim again", func() int { _, n := q.Reclaim(1<<20, nil); return n }())
					if e := q.Failures(); e != 1 {
						t.Errorf("%d failures", e)
					}
					q.Close()
					check("Complete when closed", q.Complete(1<<20))
					check("NumCompleted when closed", q.NumCompleted())
				})
			})
		}
	}
}

// The driver refuses all, or takes some, and frees one of those it refused, with and without
// older frames out. The normal build has to see it if that is the first refused one, or if
// more wait than can. The checked build sees all of them, and at once: none of the refused
// frames may go back before.
func TestEachRefusedFrameThatIsFreed(t *testing.T) {
	const batch = 6
	eachNumbered(t, func(t *testing.T, _ *rig, _ *Tx, send func(*rig, *Tx, []uint64) (int, error)) {
		build := newRig
		if c := rigs["C"]; c != nil && t.Name()[len("TestEachRefusedFrameThatIsFreed/")] == 'C' {
			build = c
		}
		for _, older := range []int{0, 1, 3} { // that are out, and of which none has come back
			for took := range batch {
				for freed := took; freed < batch; freed++ {
					for nested := range 2 {
						r := build(t, 64)
						q := r.tx(t, poolA, 0, 64, 32)
						r.pmd.adverse = func(m []uint64) int { return len(m) }
						if older > 0 {
							if n, err := send(r, q, make([]uint64, older)); n != older || err != nil {
								t.Fatal(n, err)
							}
						}
						r.pmd.adverse = func(m []uint64) int { r.pmd.free(m[freed]); return took }
						var n int
						var err error
						if nested == 1 { // from inside the callback of another batch
							q.SendFunc(1, func(int, []byte) int {
								n, err = send(r, q, make([]uint64, batch))
								return 0
							})
						} else {
							n, err = send(r, q, make([]uint64, batch))
						}
						what := fmt.Sprintf("%d out before, %d taken, number %d freed, nested %d", older, took, freed, nested)
						if want := pool.Checked() || freed == took || older+took < 1; (err != nil) != want {
							t.Fatalf("%s: %d, %v", what, n, err)
						}
						if err != nil {
							if q.NumInFlight() != older+batch || n != took && n != batch {
								t.Fatalf("%s: %d sent, %d in flight", what, n, q.NumInFlight())
							}
							census(t, r, q, nil, nil)
						}
					}
				}
			}
		}
	})
}

// What waits may not be more than what is out, also if nothing is and nobody asks for any.
func TestMoreFreedThanAreOut(t *testing.T) {
	for name, next := range map[string]func(q *Tx){
		"Complete":         func(q *Tx) { q.Complete(8) },
		"Complete(0)":      func(q *Tx) { q.Complete(0) },
		"Reclaim":          func(q *Tx) { q.Reclaim(8, nil) },
		"SendFunc":         func(q *Tx) { q.SendFunc(4, func(int, []byte) int { return 60 }) },
		"TransmitFrom":     func(q *Tx) { q.TransmitFrom(make([]byte, 60), some(4)) },
		"a short Transmit": func(q *Tx) { q.Transmit(lens(q.Alloc(4))) },
		"NumCompleted":     func(q *Tx) { q.NumCompleted() },
	} {
		for _, out := range []int{0, 2} {
			t.Run(fmt.Sprintf("%s, %d out", name, out), func(t *testing.T) {
				eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
					r := build(t, 64)
					q := r.tx(t, poolA, 0, 64, 32)
					r.pmd.adverse = func(m []uint64) int { return len(m) }
					if out > 0 {
						q.SendFunc(out, func(int, []byte) int { return 60 })
					}
					free := func(n int) {
						for i := range n {
							q.cfg.Returned.PushOne(r.regionVA + uint64(r.l.MbufOffset(i*r.l.Stride)))
						}
					}
					r.pmd.adverse = func(m []uint64) int { return 0 }
					free(out + 1)
					next(q)
					// Before NumCompleted, which would find it itself.
					if err := q.Dead(); !errors.Is(err, packetio.ErrQueueFailed) {
						t.Errorf("the queue says %v", err)
					}
					if n := q.NumCompleted(); n != 0 {
						t.Errorf("%d are said to be finished", n)
					}
				})
			})
		}
	}
}

// The driver frees a frame again that the caller has back. The queue has to end before the
// caller sends that frame once more: after that, one free too many looks like the right one.
func TestFrameFreedAgainBeforeItIsSent(t *testing.T) {
	sends := map[string]func(q *Tx, descs []packetio.Desc) (int, error){
		"Transmit": func(q *Tx, descs []packetio.Desc) (int, error) { return q.Transmit(descs), q.Dead() },
		"TransmitOffload": func(q *Tx, descs []packetio.Desc) (int, error) {
			return q.TransmitOffload(descs, make([]packetio.Offload, len(descs)))
		},
	}
	for name, send := range sends {
		for _, asked := range []bool{false, true} { // whether NumCompleted finds it first
			for _, out := range []int{0, 2} { // frames that the driver still has, and frees now
				for _, again := range []int{0, 1, 2} { // how often it frees the other one
					t.Run(fmt.Sprintf("%s, asked %v, %d out, %d too many", name, asked, out, again), func(t *testing.T) {
						eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
							r := build(t, 64)
							q := r.tx(t, poolA, 0, 64, 32)
							calls := 0
							var has []uint64
							r.pmd.adverse = func(m []uint64) int {
								calls++
								has = append(has, m...)
								return len(m)
							}
							if n, err := send(q, lens(q.Alloc(1))); n != 1 || err != nil {
								t.Fatal(n, err)
							}
							first := has[0]
							r.pmd.free(first)
							descs, _ := q.Reclaim(1, nil) // now it is the caller's
							if len(descs) != 1 {
								t.Fatal(descs)
							}
							if out > 0 {
								if n, err := send(q, lens(q.Alloc(out))); n != out || err != nil {
									t.Fatal(n, err)
								}
							}
							for _, va := range has[1:] {
								r.pmd.free(va)
							}
							for range again {
								r.pmd.free(first)
							}
							if asked && again > 0 {
								if n := q.NumCompleted(); n != 0 {
									t.Errorf("%d are said to be finished", n)
								}
								if err := q.Dead(); !errors.Is(err, packetio.ErrQueueFailed) {
									t.Errorf("the queue says %v", err)
								}
							}
							calls = 0
							n, err := send(q, lens(descs))
							if again == 0 { // all that are out are back, and that is no mistake
								if n != 1 || err != nil || calls != 1 {
									t.Errorf("%d sent, %v, %d calls", n, err, calls)
								}
								return
							}
							if n != 0 || !errors.Is(err, packetio.ErrQueueFailed) || calls != 0 {
								t.Errorf("%d sent, %v, and %d calls of the driver", n, err, calls)
							}
							if back, _ := q.Reclaim(8, nil); len(back) != 0 {
								t.Errorf("%d came back", len(back))
							}
							free := q.NumFreeFrames()
							q.Free(descs) // it is still the caller's
							if q.NumFreeFrames() != free+1 || q.PoolRejected() != 0 {
								t.Errorf("%d frames free, then %d, %d refused", free, q.NumFreeFrames(), q.PoolRejected())
							}
						})
					})
				}
			}
		}
	}
}

// Frames that waited and are used again in this call are not out any more: the driver may
// free what it takes now, and no more.
func TestMoreFreedThanWasTaken(t *testing.T) {
	const batch = 6
	for _, waiting := range []int{1, batch, 2 * batch} {
		for took := 1; took < batch; took++ {
			for more := range 3 {
				t.Run(fmt.Sprintf("%d waiting, %d taken, %d more freed", waiting, took, more), func(t *testing.T) {
					eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
						r := build(t, 64)
						q := r.tx(t, poolA, 0, 64, 32)
						r.pmd.adverse = func(m []uint64) int {
							for _, va := range m {
								r.pmd.free(va)
							}
							return len(m)
						}
						if n, err := q.TransmitFrom(make([]byte, 60), some(waiting)); n != waiting || err != nil {
							t.Fatal(n, err)
						}
						r.pmd.adverse = func(m []uint64) int {
							for i := range took + more {
								r.pmd.free(m[i%took])
							}
							return took
						}
						n, err := q.TransmitFrom(make([]byte, 60), some(batch))
						want := took
						if more > 0 {
							want = 0 // which ones it took is not certain
						}
						if n != want || (err != nil) != (more > 0) {
							t.Fatalf("%d, %v; want %d", n, err, want)
						}
						if err != nil {
							census(t, r, q, nil, nil)
						}
					})
				})
			}
		}
	}
}

// Packets of TransmitFrom for which C took a frame from the returned ring.
var reusedInC int

// A driver that keeps to the rules may finish frames in any order. The returned ring is as
// small as it gets, so slots that were read are written again in the same call.
func TestAnyOrderOfCompletion(t *testing.T) {
	const depth = 8
	ringPlaces = 2 * depth
	defer func() { ringPlaces = 1024 }()
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		overwritten, reused := 0, map[int]bool{}
		for seed := range int64(300) {
			rnd := rand.New(rand.NewSource(seed))
			r := build(t, 128)
			q := r.tx(t, poolA, 0, 64, depth)
			var rx *Rx
			if seed%3 == 0 { // some seeds forward as well
				rx = r.rx(t, poolB, 64, 64, 32)
			}
			var has []uint64
			finish := func(n int) {
				if seed%2 == 0 {
					slices.Reverse(has)
				} else {
					rnd.Shuffle(len(has), func(i, j int) { has[i], has[j] = has[j], has[i] })
				}
				for _, va := range has[:n] {
					r.pmd.free(va)
				}
				has = slices.Clone(has[n:])
			}
			r.pmd.adverse = func(m []uint64) int {
				n := rnd.Intn(len(m) + 1)
				if rnd.Intn(2) == 0 {
					n = len(m)
				}
				n = min(n, 2*depth-len(has))
				has = append(has, m[:n]...)
				switch rnd.Intn(4) {
				case 0:
					finish(rnd.Intn(len(has) + 1))
				case 1:
					finish(len(has))
				}
				return n
			}
			for step := range 200 {
				head := *q.cfg.Returned.head
				switch n := 1 + rnd.Intn(depth); rnd.Intn(7) {
				case 0, 1, 5, 6:
					if rnd.Intn(2) == 0 {
						n = depth
					}
					before := reusedInC
					q.TransmitFrom(make([]byte, 60), some(n))
					if int(*q.cfg.Returned.tail-head) > 2*depth {
						overwritten++
					}
					reused[reusedInC-before] = true
				case 2:
					q.SendFunc(n, func(int, []byte) int { return 60 })
				case 3:
					if rx != nil {
						ds := received(t, r, rx, n)
						k := q.Transmit(ds)
						rx.Recycle(ds[k:])
						ds, _ = q.Reclaim(n, nil)
						for _, d := range ds {
							if rx.Owns(d.Addr) {
								rx.Recycle([]packetio.Desc{d})
							} else {
								q.Free([]packetio.Desc{d})
							}
						}
					}
				case 4:
					q.Complete(n)
				}
				if err := q.Dead(); err != nil {
					t.Fatalf("seed %d, step %d: a driver that did nothing wrong: %v", seed, step, err)
				}
				census(t, r, q, rx, nil)
			}
		}
		if t.Name() == "TestAnyOrderOfCompletion/C" && (overwritten < 100 || len(reused) <= depth) {
			t.Errorf("slots were written again %d times, and %d numbers of frames were reused: this does not test much", overwritten, len(reused))
		}
	})
}

// Whatever a driver does wrong, no frame is in two places for the caller, before or after.
func TestNoFrameTwiceWhateverTheDriverDoes(t *testing.T) {
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		failed := 0
		for seed := range int64(400) {
			rnd := rand.New(rand.NewSource(seed))
			r := build(t, 128)
			q := r.tx(t, poolA, 0, 64, 16)
			rx := r.rx(t, poolB, 64, 64, 32)
			var has []uint64
			var caller []packetio.Desc
			at := 20 + rnd.Intn(40)
			step := 0
			kind := rnd.Intn(6)
			r.pmd.adverse = func(m []uint64) int {
				n := rnd.Intn(len(m) + 1)
				if step >= at {
					switch {
					case kind == 0 && n < len(m):
						r.pmd.free(m[n])
						return n
					case kind == 1 && n > 0 && n < len(m):
						m[n-1], m[n] = m[n], m[n-1]
						return n
					case kind == 2:
						return len(m) + 1
					case kind == 3 && n < len(m):
						for range 40 {
							r.pmd.free(m[len(m)-1])
						}
						return n
					case kind == 4 && pool.Checked() && n < len(m):
						r.pmd.free(m[len(m)-1])
						return n
					case kind == 5 && pool.Checked() && len(has) > 0:
						r.pmd.free(has[0])
						r.pmd.free(has[0])
						return 0
					}
				}
				has = append(has, m[:n]...)
				k := rnd.Intn(len(has) + 1)
				for _, va := range has[:k] {
					r.pmd.free(va)
				}
				has = slices.Clone(has[k:])
				return n
			}
			for ; step < 100; step++ {
				switch n := 1 + rnd.Intn(8); rnd.Intn(6) {
				case 0:
					q.TransmitFrom(make([]byte, 60), some(n))
				case 1:
					q.SendFunc(n, func(int, []byte) int { return 60 })
				case 2:
					if len(caller) < 40 {
						for range n {
							r.pmd.deliver(make([]byte, 60))
						}
						rx.Fill(n)
						caller = append(caller, rx.Receive(n)...)
					}
				case 3:
					k := min(n, len(caller))
					k = q.Transmit(caller[:k])
					caller = slices.Clone(caller[k:])
				case 4:
					q.Complete(n)
				case 5:
					caller, _ = q.Reclaim(n, caller)
				}
				census(t, r, q, rx, caller)
			}
			if q.Dead() != nil {
				failed++
			}
		}
		if failed < 150 {
			t.Errorf("%d of 400 queues failed, so this does not test much", failed)
		}
	})
}

// The driver gives back a buffer that the caller has, in each of the ways it can. The
// supply has more places than there are buffers, so its room says nothing.
func TestReceiveQueueGetsMoreThanIsOut(t *testing.T) {
	entries := func(n int) ([]byte, []packetio.Desc) {
		into := make([]packetio.Desc, n)
		for i := range into {
			into[i] = packetio.Desc{Addr: uint64(i * 64), Len: 64}
		}
		return make([]byte, 64*n), into
	}
	for name, give := range map[string]func(r *rig, q *Rx, vas []uint64){
		"returned, then Fill": func(r *rig, q *Rx, vas []uint64) {
			for _, va := range vas {
				r.pmd.free(va)
			}
			q.DrainReturned()
			q.Fill(1)
		},
		"returned, then ReceiveInto": func(r *rig, q *Rx, vas []uint64) {
			for _, va := range vas {
				r.pmd.free(va)
			}
			q.ReceiveInto(entries(8))
		},
		"received": func(r *rig, q *Rx, vas []uint64) {
			q.cfg.PMD = &givesPMD{vas: vas}
			if n := len(q.Receive(8)); n != 0 {
				panic(n)
			}
		},
		"received, and one returned": func(r *rig, q *Rx, vas []uint64) {
			r.pmd.free(vas[0])
			q.cfg.PMD = &givesPMD{vas: vas[1:2]}
			if n := len(q.Receive(8)); n != 0 {
				panic(n)
			}
		},
		"received in a chain": func(r *rig, q *Rx, vas []uint64) {
			link(r, vas)
			q.cfg.PMD = &givesPMD{vas: vas[:1]}
			q.Receive(8)
		},
		"received in a chain that claims to be one": func(r *rig, q *Rx, vas []uint64) {
			link(r, vas)
			mbuf.SetNbSegs(r.region, int(vas[0]-r.regionVA), 1)
			q.cfg.PMD = &givesPMD{vas: vas[:1]}
			q.Receive(8)
		},
		"received into memory in a chain that claims to be one": func(r *rig, q *Rx, vas []uint64) {
			link(r, vas)
			mbuf.SetNbSegs(r.region, int(vas[0]-r.regionVA), 1)
			q.cfg.PMD = &givesPMD{vas: vas[:1]}
			q.ReceiveInto(entries(8))
		},
		"received into memory": func(r *rig, q *Rx, vas []uint64) {
			q.cfg.PMD = &givesPMD{vas: vas}
			q.ReceiveInto(entries(8))
		},
		"received into memory in a chain": func(r *rig, q *Rx, vas []uint64) {
			link(r, vas)
			q.cfg.PMD = &givesPMD{vas: vas[:1]}
			q.ReceiveInto(entries(8))
		},
	} {
		for _, has := range []int{0, 1} { // what the driver does have, and gives as well
			for _, supplied := range []int{0, 5} {
				t.Run(fmt.Sprintf("%s, with %d and %d", name, has, supplied), func(t *testing.T) {
					if strings.HasSuffix(name, "claims to be one") && has == 1 && !pool.Checked() {
						t.Skip("only the checked build looks at the next buffer")
					}
					eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
						r := build(t, 128)
						q := r.rx(t, poolB, 64, 24, 32)
						r.tx(t, poolA, 0, 64, 32)
						r.pmd.bulk = 1
						caller := received(t, r, q, 4)
						for q.cfg.Supply.Len() > 0 {
							va, _ := r.pmd.take()
							r.pmd.free(va)
						}
						q.DrainReturned()
						q.Fill(supplied + has)
						var vas []uint64
						for range has {
							va, _ := r.pmd.take()
							vas = append(vas, va)
						}
						for _, d := range caller[:2] {
							vas = append(vas, r.regionVA+uint64(r.l.MbufOffset(int(r.frameOf(d.Addr)))))
						}
						free, out := q.NumFreeFrames(), q.NumOutstanding()
						if q.Dead() != nil || out != supplied+has {
							t.Fatal(q.Dead(), out)
						}
						give(r, q, vas)
						if err := q.Dead(); !errors.Is(err, packetio.ErrQueueFailed) {
							t.Fatalf("the queue says %v", err)
						}
						// ReceiveInto may have posted what was free before.
						if q.NumFreeFrames()+q.NumOutstanding() != free+out || q.NumOutstanding() < 0 || q.Failures() != 1 {
							t.Errorf("%d free and %d out, want %d in all", q.NumFreeFrames(), q.NumOutstanding(), free+out)
						}
						seen := map[uint64]bool{}
						for _, f := range q.pool.Top(q.pool.Len()) {
							seen[f] = true
						}
						for _, d := range caller {
							if seen[r.frameOf(d.Addr)] {
								t.Errorf("the frame at %#x is free, and the caller has it", d.Addr)
							}
						}
						if n := q.Fill(8) + len(q.Receive(8)) + q.DrainReturned(); n != 0 {
							t.Errorf("a failed queue did something: %d", n)
						}
					})
				})
			}
		}
	}
}

// link makes one packet of the buffers.
func link(r *rig, vas []uint64) {
	for i, va := range vas {
		next := uint64(0)
		if i+1 < len(vas) {
			next = vas[i+1]
		}
		linkMbuf(r, va, next)
	}
	mbuf.SetNbSegs(r.region, int(vas[0]-r.regionVA), uint16(len(vas)))
}

// givesPMD is a driver that receives these once.
type givesPMD struct {
	oneShotPMD
	vas []uint64
}

func (p *givesPMD) RxBurst(out []uint64) int {
	n := copy(out, p.vas)
	p.vas = p.vas[n:]
	return n
}

// Transmit makes Complete look whose a frame is, but not if it sent nothing.
func TestOnlyWhatWasSentMakesAQueueShared(t *testing.T) {
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		r := build(t, 128)
		rx := r.rx(t, poolB, 64, 64, 32)
		q := r.tx(t, poolA, 0, 64, 32)
		ds := received(t, r, rx, 2)
		r.pmd.refuse = true
		q.Transmit(nil)
		q.TransmitOffload(nil, nil)
		if n := q.Transmit(ds); n != 0 || q.shared {
			t.Errorf("sent %d, shared %v", n, q.shared)
		}
		r.pmd.refuse = false
		if n := q.Transmit(ds); n != 2 || !q.shared {
			t.Errorf("sent %d, shared %v", n, q.shared)
		}
		q.Transmit(nil)
		if !q.shared {
			t.Error("not shared any more")
		}
	})
}

// Only what reached the driver is a poke.
func TestAPokeThatIsNotMadeIsNotCounted(t *testing.T) {
	r := newRig(t, 64)
	q := r.tx(t, poolA, 0, 64, 32)
	q.SendFunc(4, func(int, []byte) int { return 60 })
	q.cfg.PMD = noPoke{r.pmd}
	q.Complete(8)
	if n := q.Stats.Pokes.Load(); n != 0 {
		t.Errorf("%d counted", n)
	}
	q.cfg.PMD = r.pmd
	q.Complete(8)
	if n := q.Stats.Pokes.Load(); n != 1 {
		t.Errorf("%d counted, want 1", n)
	}
}

type noPoke struct{ PMD }

func (noPoke) Poke(int) bool { return false }

// linkMbuf makes a packet of an mbuf, with this one next.
func linkMbuf(r *rig, va, next uint64) {
	m := int(va - r.regionVA)
	mbuf.PrepareTx(r.region, m, poolB, uint16(r.l.Headroom), 60)
	mbuf.SetNext(r.region, m, next)
}

// lose marks a returned ring as one that something did not fit into, as the mempool does.
func lose(r *Ring) {
	_, at := r.Raw()
	atomic.StoreUint32(&at.Lost, 1)
}

// When what the driver frees does not fit the returned ring, the queue has failed for
// whoever comes next, whatever they call first and also when the number of those that wait
// in the ring is a possible one.
func TestOverflowOfTheReturnedRing(t *testing.T) {
	one := []packetio.Desc{{Len: 60}}
	ways := map[string]func(q *Tx, own []packetio.Desc) int{
		"NumCompleted": func(q *Tx, _ []packetio.Desc) int { return q.NumCompleted() },
		"NumFreeSlots": func(q *Tx, _ []packetio.Desc) int { return q.NumFreeSlots() },
		"Complete":     func(q *Tx, _ []packetio.Desc) int { return q.Complete(64) },
		"Alloc":        func(q *Tx, _ []packetio.Desc) int { return len(q.Alloc(4)) },
		"AllocOwn":     func(q *Tx, _ []packetio.Desc) int { return len(q.AllocOwn(4)) },
		"Transmit":     func(q *Tx, own []packetio.Desc) int { return q.Transmit(own) },
		"TransmitOffload": func(q *Tx, own []packetio.Desc) int {
			n, _ := q.TransmitOffload(own, make([]packetio.Offload, 1))
			return n
		},
		"SendFunc": func(q *Tx, _ []packetio.Desc) int {
			n, _ := q.SendFunc(4, func(int, []byte) int { return 60 })
			return n
		},
		"TransmitFrom": func(q *Tx, _ []packetio.Desc) int { n, _ := q.TransmitFrom(make([]byte, 60), one); return n },
		"Reclaim":      func(q *Tx, _ []packetio.Desc) int { return 0 },
	}
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		for name, call := range ways {
			for _, back := range []int{0, 5, 13} { // 13 are out
				r := build(t, 128)
				rx := r.rx(t, poolB, 64, 64, 64)
				q := r.tx(t, poolA, 0, 64, 32)
				q.cfg.PMD = r.pmd
				var has []uint64
				r.pmd.adverse = func(m []uint64) int { has = append(has, m...); return len(m) }
				own := lens(slices.Clone(q.Alloc(1)))
				if q.Transmit(received(t, r, rx, 16)) != 16 {
					t.Fatal("not sent")
				}
				for _, va := range has[:3] {
					r.pmd.free(va)
				}
				q.Complete(16) // which are held for Reclaim now
				for _, va := range has[3:][:back] {
					r.pmd.free(va)
				}
				lose(q.cfg.Returned)
				r.pmd.adverse = func([]uint64) int { t.Errorf("%s: the driver was called", name); return 0 }
				_, at := q.cfg.Returned.Raw()
				was := *at
				if n := call(q, own); n != 0 {
					t.Errorf("%s with %d back: %d", name, back, n)
				}
				if name != "Reclaim" && (q.Failures() != 1 || !errors.Is(q.Dead(), errOverflow)) {
					t.Errorf("%s with %d back: the queue says %v", name, back, q.Dead())
				}
				mine, n := q.Reclaim(64, nil)
				if n != 3 || len(mine) != 3 {
					t.Errorf("%s: %d came home, want the 3 that were held", name, n)
				}
				for _, call := range ways {
					call(q, own)
				}
				if q.Failures() != 1 || *at != was || q.NumInFlight() != 13 {
					t.Errorf("%s with %d back: %v, the ring went from %+v to %+v, %d in flight", name, back, q.Dead(), was, *at, q.NumInFlight())
				}
				r.pmd.adverse = nil
				census(t, r, q, rx, append(mine, own...))
			}
		}
	})
}

// It may also happen during a burst.
func TestOverflowDuringABurst(t *testing.T) {
	eachNumbered(t, func(t *testing.T, r *rig, q *Tx, send func(*rig, *Tx, []uint64) (int, error)) {
		took := 0
		r.pmd.adverse = func(m []uint64) int { lose(q.cfg.Returned); took = len(m) - 1; return took }
		n, err := send(r, q, make([]uint64, 16))
		failed(t, r, q, 0, n, 0, err, "")
		if q.NumCompleted() != 0 || q.NumFreeSlots() != 0 || q.NumInFlight() != 16 { // the refused one, too
			t.Errorf("the queue goes on, with %d in flight", q.NumInFlight())
		}
	})
}

// The same for a receive queue.
func TestOverflowOfAReceiveQueue(t *testing.T) {
	into := func(q *Rx) int {
		n, tooLong, err := q.ReceiveInto(make([]byte, 64*8), []packetio.Desc{{Len: 64}, {Addr: 64, Len: 64}})
		if !errors.Is(err, errOverflow) {
			return -1
		}
		return n + tooLong
	}
	ways := map[string]func(q *Rx) int{
		"Fill":          func(q *Rx) int { return q.Fill(8) },
		"Receive":       func(q *Rx) int { return len(q.Receive(8)) },
		"ReceiveApart":  func(q *Rx) int { return len(q.ReceiveApart(8)) },
		"ReceiveInto":   into,
		"DrainReturned": func(q *Rx) int { return q.DrainReturned() },
	}
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		for name, call := range ways {
			for _, during := range []bool{false, true} {
				if during && !strings.HasPrefix(name, "Receive") {
					continue
				}
				r := build(t, 128)
				q := r.rx(t, poolA, 0, 128, 64)
				q.Fill(100)
				for range 8 {
					r.pmd.deliver(make([]byte, 60))
				}
				if during {
					q.cfg.PMD = losing{r.pmd, q.cfg.Returned}
				} else {
					q.cfg.Returned.PushOne(q.cfg.Supply.peek()[0]) // one waits
					lose(q.cfg.Returned)
				}
				supply, returned, out := q.cfg.Supply.Len(), q.cfg.Returned.Len(), q.NumOutstanding()
				if n := call(q); n != 0 || !errors.Is(q.Dead(), errOverflow) || q.Failures() != 1 {
					t.Errorf("%s: %d, and the queue says %v", name, n, q.Dead())
				}
				if !during && (q.cfg.Supply.Len() != supply || q.cfg.Returned.Len() != returned || q.NumOutstanding() != out) {
					t.Errorf("%s: something was moved", name)
				}
			}
		}
	})
}

// losing is a driver whose frees do not fit while it is asked for packets.
type losing struct {
	*fakePMD
	returned *Ring
}

func (l losing) RxBurst(out []uint64) int {
	lose(l.returned)
	return l.fakePMD.RxBurst(out)
}

// The driver frees frame A a second time while it keeps B, and then gets A once more. The
// numbers are right, so only the checked build can see it, and only before A is sent.
func TestFrameFreedAgainWhileAnotherIsOut(t *testing.T) {
	if !pool.Checked() {
		t.Skip("only the checked build looks for this")
	}
	for name, send := range map[string]func(q *Tx, a []packetio.Desc, stale func()) (int, error){
		"Transmit": func(q *Tx, a []packetio.Desc, stale func()) (int, error) {
			stale()
			return q.Transmit(a), q.Dead()
		},
		"TransmitOffload": func(q *Tx, a []packetio.Desc, stale func()) (int, error) {
			stale()
			return q.TransmitOffload(a, make([]packetio.Offload, 1))
		},
		"SendFunc": func(q *Tx, a []packetio.Desc, stale func()) (int, error) {
			q.Free(a) // the next one that it takes
			return q.SendFunc(1, func(int, []byte) int { stale(); return 60 })
		},
		"TransmitFrom": func(q *Tx, a []packetio.Desc, stale func()) (int, error) {
			q.Free(a)
			stale()
			return q.TransmitFrom(make([]byte, 60), some(1))
		},
	} {
		t.Run(name, func(t *testing.T) {
			eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
				r := build(t, 64)
				q := r.tx(t, poolA, 0, 64, 32)
				var has []uint64
				r.pmd.adverse = func(m []uint64) int { has = append(has, m...); return len(m) }
				if q.Transmit(lens(q.Alloc(1))) != 1 || q.Transmit(lens(q.Alloc(1))) != 1 {
					t.Fatal("not sent")
				}
				r.pmd.free(has[0])
				a, _ := q.Reclaim(1, nil)
				if len(a) != 1 {
					t.Fatal(a)
				}
				r.pmd.adverse = func([]uint64) int { t.Error("the driver was called"); return 0 }
				n, err := send(q, lens(a), func() { r.pmd.free(has[0]) })
				if n != 0 || !errors.Is(err, packetio.ErrQueueFailed) {
					t.Errorf("%d sent, %v", n, err)
				}
				if back, _ := q.Reclaim(8, nil); len(back) != 0 {
					t.Errorf("%d came back", len(back))
				}
			})
		})
	}
}

// A queue that has only sent its own frames gets one of another queue back. It may not
// become a good one because the next batch is one of Transmit.
func TestTheFirstTransmitDoesNotHideAForeignFrame(t *testing.T) {
	for name, send := range map[string]func(q *Tx, descs []packetio.Desc) (int, error){
		"Transmit": func(q *Tx, descs []packetio.Desc) (int, error) { return q.Transmit(descs), q.Dead() },
		"TransmitOffload": func(q *Tx, descs []packetio.Desc) (int, error) {
			return q.TransmitOffload(descs, make([]packetio.Offload, len(descs)))
		},
	} {
		for _, foreign := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, foreign %v", name, foreign), func(t *testing.T) {
				eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
					r := build(t, 128)
					rx := r.rx(t, poolB, 64, 64, 32)
					q := r.tx(t, poolA, 0, 64, 32)
					mine := received(t, r, rx, 1)
					var has []uint64
					r.pmd.adverse = func(m []uint64) int { has = append(has, m...); return len(m) }
					if n, err := q.SendFunc(1, func(int, []byte) int { return 60 }); n != 1 || err != nil {
						t.Fatal(n, err)
					}
					back := has[0]
					if foreign {
						back = r.regionVA + uint64(r.l.MbufOffset(int(r.frameOf(mine[0].Addr))))
					}
					q.cfg.Returned.PushOne(back)
					n, err := send(q, lens(q.Alloc(1)))
					if !foreign {
						if n != 1 || err != nil {
							t.Errorf("%d sent, %v", n, err)
						}
						return
					}
					if n != 0 || !errors.Is(err, packetio.ErrQueueFailed) || q.Stats.Foreign.Load() != 1 || len(has) != 1 {
						t.Errorf("%d sent, %v, %d foreign, the driver has %d", n, err, q.Stats.Foreign.Load(), len(has))
					}
					if got, _ := q.Reclaim(8, nil); len(got) != 0 {
						t.Errorf("Reclaim gave %v, and the caller has %v", got, mine)
					}
				})
			})
		}
	}
}

// The mbuf is one of the queue's own and says nothing of other memory, but its buffer is
// somewhere else.
func TestReceiveQueueGetsAMovedBuffer(t *testing.T) {
	into := func(q *Rx) int {
		n, tooLong, _ := q.ReceiveInto(make([]byte, 64*8), []packetio.Desc{{Len: 64}, {Addr: 64, Len: 64}})
		return n + tooLong
	}
	for name, call := range map[string]func(r *rig, q *Rx, vas []uint64) int{
		"Receive": func(_ *rig, q *Rx, _ []uint64) int { return len(q.Receive(8)) },
		"Receive a chain": func(r *rig, q *Rx, vas []uint64) int {
			link(r, vas)
			q.cfg.PMD.(*givesPMD).vas = vas[:1]
			return len(q.Receive(8))
		},
		"ReceiveInto": func(_ *rig, q *Rx, _ []uint64) int { return into(q) },
	} {
		for _, by := range []uint64{0, 8, 1 << 20, ^uint64(63)} {
			t.Run(fmt.Sprintf("%s, moved by %#x", name, by), func(t *testing.T) {
				eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
					r := build(t, 64)
					q := r.rx(t, poolB, 0, 64, 32)
					q.Fill(8)
					var vas []uint64
					for range 2 {
						va, _ := r.pmd.take()
						linkMbuf(r, va, 0)
						vas = append(vas, va)
					}
					m := int(vas[1] - r.regionVA)
					at := mbuf.BufAddr(r.region, m)
					mbuf.SetBuffer(r.region, m, at+by, at+by, uint16(r.l.BufferLen()))
					q.cfg.PMD = &givesPMD{vas: vas}
					n, out := call(r, q, vas), q.NumOutstanding()
					if by == 0 {
						if q.Dead() != nil {
							t.Error(q.Dead())
						}
						return
					}
					if n > 1 || !errors.Is(q.Dead(), errElsewhere) || q.Stats.Foreign.Load() != 1 || out < 7 {
						t.Errorf("%d packets, %v, %d foreign, %d out", n, q.Dead(), q.Stats.Foreign.Load(), out)
					}
				})
			})
		}
	}
}

// The ring overflows in a burst that the driver takes whole. The packets count, and the
// error is there at once.
func TestOverflowDuringABurstThatIsTaken(t *testing.T) {
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		for _, bad := range []bool{false, true} { // a descriptor behind them that is refused
			r := build(t, 64)
			q := r.tx(t, poolA, 0, 64, 32)
			r.pmd.adverse = func(m []uint64) int { lose(q.cfg.Returned); return len(m) }
			ds := lens(q.Alloc(3))
			if bad {
				ds[2].Len = 0
			} else {
				ds = ds[:2]
			}
			n, err := q.TransmitOffload(ds, make([]packetio.Offload, len(ds)))
			if n != 2 || !errors.Is(err, errOverflow) || err != q.Dead() || q.Stats.Packets.Load() != 2 {
				t.Errorf("%d, %v, %d counted; the queue says %v", n, err, q.Stats.Packets.Load(), q.Dead())
			}
		}
	})
}

// A bad first entry is the caller's mistake, and no sign of a queue that is short of
// anything.
func TestABadEntryIsNotBackpressure(t *testing.T) {
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		for name, frames := range map[string]int{"no frame is free": 16, "the ring is full": 64} {
			r := build(t, 64)
			q := r.tx(t, poolA, 0, frames, 16)
			r.pmd.adverse = func(m []uint64) int { return len(m) }
			if name == "the ring is full" {
				if k := q.Transmit(lens(q.Alloc(16))); k != 16 {
					t.Fatal(k)
				}
			} else {
				q.Alloc(16)
			}
			q.held.Push(0) // so that NumFreeSlots counts, and is 0 on the full ring
			for _, d := range []packetio.Desc{{Len: 60}, {}} {
				full, empty := q.Stats.RingFull.Load(), q.Stats.PoolEmpty.Load()
				n, err := q.TransmitFrom(make([]byte, 60), []packetio.Desc{d})
				more := q.Stats.RingFull.Load() + q.Stats.PoolEmpty.Load() - full - empty
				if d.Len == 0 && (n != 0 || !errors.Is(err, packetio.ErrBadLength) || more != 0) {
					t.Errorf("%s, a bad entry: %d, %v, and %d counted", name, n, err, more)
				}
				if d.Len != 0 && (n != 0 || err != nil || more != 1) {
					t.Errorf("%s: %d, %v, and %d counted", name, n, err, more)
				}
			}
		}
	})
}

// A failed queue has room for nothing, and says so.
func TestNoRoomInAFailedQueue(t *testing.T) {
	r := newRig(t, 128)
	rx, tx := r.rx(t, poolB, 64, 64, 32), r.tx(t, poolA, 0, 64, 32)
	if rx.NumFreeFillSlots() == 0 || tx.NumFreeSlots() == 0 {
		t.Fatal("no room in a new queue")
	}
	lose(rx.cfg.Returned)
	lose(tx.cfg.Returned)
	if a, b := rx.NumFreeFillSlots(), tx.NumFreeSlots(); a != 0 || b != 0 {
		t.Errorf("room for %d to receive and %d to send", a, b)
	}
	if rx.Fill(1) != 0 {
		t.Error("a failed queue took a frame")
	}
}

// An entry that C refuses is one that Go has an error for. If they ever differ, the call
// must not say that there was nothing to do.
func TestARefusalNobodyCanExplain(t *testing.T) {
	r := newRig(t, 128)
	r.resets = true
	rx, tx := r.rx(t, poolB, 64, 64, 32), r.tx(t, poolA, 0, 64, 32)
	rx.cfg.Into, tx.cfg.Copier = refusesAll{}, refusesAll{}
	if n, _, err := rx.ReceiveInto(make([]byte, 60), some(1)); n != 0 || !errors.Is(err, errRefused) || err != rx.Dead() {
		t.Errorf("ReceiveInto: %d, %v, %v", n, err, rx.Dead())
	}
	if n, err := tx.TransmitFrom(make([]byte, 60), some(1)); n != 0 || !errors.Is(err, errRefused) || err != tx.Dead() {
		t.Errorf("TransmitFrom: %d, %v, %v", n, err, tx.Dead())
	}
}

type refusesAll struct{}

func (refusesAll) CopyBurst([]byte, []packetio.Desc, []uint64, int) count.Into {
	return count.Into{Bad: true}
}

func (refusesAll) CopyFrames(_ []byte, _ []packetio.Desc, _ int, frames, scratch []uint64, _ *count.Tx) (int, int, count.Fault, bool) {
	for i, f := range frames {
		scratch[i] = f + testRegionVA + 64
	}
	return 0, 0, 0, true
}

func TestAFaultWithoutAName(t *testing.T) {
	r := newRig(t, 64)
	q := r.tx(t, poolA, 0, 64, 32)
	if n := q.broken(count.Excess+1, 3, 5, func(int) uint32 { return 60 }); n != 0 || !strings.Contains(q.Dead().Error(), "a bug in packetio") {
		t.Errorf("%d, %v", n, q.Dead())
	}
}

// Fill has looked at how many frames are free. If there are fewer when it takes them, a
// second goroutine is in the queue, which is not allowed. That is an error and no panic.
func TestFreeFramesGoneDuringFill(t *testing.T) {
	for _, n := range []int{4, -1} {
		r := newRig(t, 128)
		q := r.rx(t, poolA, 0, 128, 64)
		q.cfg.SupplyResets = true
		q.pool.Pop(q.pool.Len()-3, nil)
		if got := q.fillPlain(n); got != 0 || !errors.Is(q.Dead(), errTwoUsers) || !errors.Is(q.Dead(), packetio.ErrQueueFailed) {
			t.Errorf("%d frames of 3: %d, and the queue says %v", n, got, q.Dead())
		}
		if q.pool.Len() != 3 || q.cfg.Supply.Len() != 0 || q.NumOutstanding() != 0 {
			t.Errorf("%d frames of 3: %d are free, the supply has %d, the driver %d", n,
				q.pool.Len(), q.cfg.Supply.Len(), q.NumOutstanding())
		}
	}
}

// The returned ring can overflow only with more in it than was sent. Its mark is the better
// explanation.
func TestTransmitNamesAnOverflowFirst(t *testing.T) {
	r := newRig(t, 64)
	q := r.tx(t, poolA, 0, 64, 32)
	descs := lens(q.Alloc(1))
	q.cfg.Returned.PushOne(q.mbufVA)
	lose(q.cfg.Returned)
	if n := q.Transmit(descs); n != 0 || !errors.Is(q.Dead(), errOverflow) {
		t.Errorf("%d, and the queue says %v", n, q.Dead())
	}
}

// Complete asks the driver for finished frames, but not for those of a failed queue.
func TestAFailedQueueLeavesTheDriverAlone(t *testing.T) {
	r := newRig(t, 64)
	q := r.tx(t, poolA, 0, 64, 32)
	r.pmd.adverse = func(m []uint64) int { return len(m) } // and frees nothing
	if n := q.Transmit(lens(q.Alloc(4))); n != 4 {
		t.Fatal(n)
	}
	q.Complete(4)
	asked := q.Stats.Pokes.Load()
	q.fail(errFreedMore)
	if n := q.Complete(4); n != 0 || asked == 0 || q.Stats.Pokes.Load() != asked {
		t.Errorf("%d frames, and the driver was asked %d times before and %d in all", n, asked, q.Stats.Pokes.Load())
	}
}

// The same in a burst of which the driver takes a part.
func TestOverflowDuringABurstThatIsPartlyRefused(t *testing.T) {
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		for _, more := range []bool{false, true} { // whether the number is wrong as well
			r := build(t, 64)
			q := r.tx(t, poolA, 0, 64, 32)
			r.pmd.adverse = func(m []uint64) int {
				if more {
					for range len(m) {
						q.cfg.Returned.PushOne(m[0] + 1)
					}
				}
				lose(q.cfg.Returned)
				return len(m) - 2
			}
			if n, err := q.SendFunc(8, func(int, []byte) int { return 60 }); n != 0 || !errors.Is(err, errOverflow) {
				t.Errorf("wrong number %v: %d, %v", more, n, err)
			}
		}
	})
}
