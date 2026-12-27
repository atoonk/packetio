//go:build linux

package afpacket

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/internal/pool"
	"golang.org/x/sys/unix"
)

// socketTx is a queue that really sends, into a socket pair. The socket holds a
// few hundred packets and is then full, like a device queue, until drain is
// called.
func socketTx(t *testing.T, r *region, first, frames int, gso bool) (q *TxQueue, drain func()) {
	t.Helper()
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_DGRAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { unix.Close(fds[0]); unix.Close(fds[1]) })
	buf := make([]byte, 1<<16)
	return newTxQueue(r, fds[0], first, frames, gso), func() {
		for {
			if _, err := unix.Read(fds[1], buf); err != nil {
				return
			}
		}
	}
}

// One queue sends received frames of two receive queues, allocated frames and
// SendFunc's, in every way this backend has, at random. After every call each
// frame is looked for, and has to be in one place it may be in.
func TestMixedUseKeepsEveryFrame(t *testing.T) {
	var forwarded, generated, short, held, kept, chained int
	for seed := int64(1); seed <= 40; seed++ {
		rnd := rand.New(rand.NewSource(seed))
		gso := seed%2 == 0
		const frameSize, txFrames, rxFrames = 2048, 64, 96
		r := testRegion(t, 2*txFrames+2*rxFrames, frameSize)
		type queue struct {
			*TxQueue
			drain func()
		}
		var txs []queue
		for i := 0; i < 2; i++ {
			q, drain := socketTx(t, r, i*txFrames, txFrames, gso)
			txs = append(txs, queue{q, drain})
		}
		var rx []*pool.Frames // what a receive queue is, as far as frames go
		for i := 0; i < 2; i++ {
			rx = append(rx, pool.New(2*txFrames+i*rxFrames, rxFrames, frameSize))
		}
		caller := map[uint64]packetio.Desc{}
		sentBy := map[uint64]string{}
		op := ""
		// What each queue's Alloc returned last, and a copy of it.
		var lent, was [2][]packetio.Desc
		own := func(ds []packetio.Desc) {
			for _, d := range ds {
				f := d.Addr / frameSize
				if _, has := caller[f]; has {
					t.Fatalf("seed %d, %s: the caller was given frame %d, which it has", seed, op, f)
				}
				caller[f] = d
			}
		}
		home := func(d packetio.Desc) {
			f := d.Addr / frameSize
			delete(caller, f)
			if f < 2*txFrames {
				txs[f/txFrames].Free([]packetio.Desc{d})
				return
			}
			rx[(f-2*txFrames)/rxFrames].Push(f * frameSize)
		}
		look := func() {
			for i := range lent {
				if !slices.Equal(lent[i], was[i]) {
					t.Fatalf("seed %d, %s: Alloc returned %v, and the slice now says %v", seed, op, was[i], lent[i])
				}
			}
			where := map[uint64]string{}
			put := func(place string, f uint64) {
				if where[f] != "" {
					t.Fatalf("seed %d, %s: frame %d is in two places: %s and %s", seed, op, f, where[f], place)
				}
				where[f] = place
			}
			free := func(place string, p *pool.Frames) {
				for _, a := range p.Pop(p.Len(), nil) {
					put(place, a/frameSize)
					delete(sentBy, a/frameSize)
					p.Push(a)
				}
				if p.Rejected() != 0 {
					t.Fatalf("seed %d, %s: %s refused %d frames", seed, op, place, p.Rejected())
				}
			}
			for i, q := range txs {
				for j, d := range q.pending {
					f := d.Addr / frameSize
					put("pending", f)
					if j < q.held && f/txFrames == uint64(i) {
						t.Fatalf("seed %d, %s: queue %d holds its own frame %d", seed, op, i, f)
					}
				}
				free(fmt.Sprint("transmit pool ", i), q.pool)
				st, _ := q.Stats()
				if q.NumInFlight() != len(q.pending) || q.NumCompleted() != len(q.pending)-q.held ||
					q.NumFreeSlots() != maxPending-len(q.pending) || st.Backend["held"] != uint64(q.held) ||
					st.Completed != st.Packets-uint64(q.NumCompleted()) {
					t.Fatalf("seed %d, %s: %d in flight, %d completed, %+v; %d pending and %d held",
						seed, op, q.NumInFlight(), q.NumCompleted(), st, len(q.pending), q.held)
				}
			}
			for i, p := range rx {
				free(fmt.Sprint("receive pool ", i), p)
			}
			for f := range caller {
				put("the caller", f)
			}
			if len(where) != 2*txFrames+2*rxFrames {
				t.Fatalf("seed %d, %s: %d of %d frames are somewhere", seed, op, len(where), 2*txFrames+2*rxFrames)
			}
		}
		reclaim := func(i, max int) {
			q := txs[i]
			had, first := q.NumInFlight(), packetio.Desc{Addr: 1, Len: 2, Options: 3}
			out := q.Reclaim(max, []packetio.Desc{first})
			done := had - q.NumInFlight()
			if out[0] != first || done > max || len(out)-1 > done {
				t.Fatalf("seed %d, %s: Reclaim(%d) dealt with %d and gave %d", seed, op, max, done, len(out)-1)
			}
			for _, d := range out[1:] {
				if by := sentBy[d.Addr/frameSize]; by != "Transmit" {
					t.Fatalf("seed %d, %s: gave the caller frame %d, sent by %q", seed, op, d.Addr/frameSize, by)
				}
			}
			kept += done - (len(out) - 1)
			own(out[1:])
			for _, p := range []*pool.Frames{txs[0].pool, txs[1].pool} {
				for _, a := range p.Pop(p.Len(), nil) {
					if sentBy[a/frameSize] == "Transmit" {
						t.Fatalf("seed %d, %s: kept frame %d, which the caller sent", seed, op, a/frameSize)
					}
					p.Push(a)
				}
			}
		}
		for step := 0; step < 400; step++ {
			i := rnd.Intn(2)
			q := txs[i]
			switch what := rnd.Intn(9); what {
			case 0, 1:
				op = fmt.Sprintf("step %d, receive", step)
				for _, a := range rx[i].Pop(rnd.Intn(24), nil) {
					own([]packetio.Desc{{Addr: a + frameHeadroom, Len: 60}})
				}
			case 2:
				op = fmt.Sprintf("step %d, Alloc", step)
				lent[i] = q.Alloc(rnd.Intn(12))
				was[i] = slices.Clone(lent[i])
				own(lent[i])
			case 3, 4:
				op = fmt.Sprintf("step %d, Transmit", step)
				var ds []packetio.Desc
				for f := uint64(0); f < 2*txFrames+2*rxFrames; f++ {
					// An allocated frame goes out by the queue it is from.
					if d, has := caller[f]; has && (f >= 2*txFrames || f/txFrames == uint64(i)) && rnd.Intn(3) == 0 {
						d.Len, d.Options = 60, rnd.Uint32()&^packetio.OptContinued
						ds = append(ds, d)
					}
				}
				rnd.Shuffle(len(ds), func(i, j int) { ds[i], ds[j] = ds[j], ds[i] })
				if what == 4 {
					for j := range ds[:max(len(ds)-1, 0)] {
						if rnd.Intn(2) == 0 {
							ds[j].Options |= packetio.OptContinued
							chained++
						}
					}
				}
				var n int
				if gso && rnd.Intn(2) == 0 {
					var err error
					if n, err = q.TransmitOffload(ds, make([]packetio.Offload, len(ds))); err != nil {
						t.Fatal(err)
					}
				} else {
					n = q.Transmit(ds)
				}
				if n < len(ds) {
					short++
				}
				for _, d := range ds[:n] {
					f := d.Addr / frameSize
					delete(caller, f)
					sentBy[f] = "Transmit"
					if f >= 2*txFrames {
						forwarded++
					}
				}
			case 5:
				op = fmt.Sprintf("step %d, SendFunc", step)
				stop, fail := rnd.Intn(16), rnd.Intn(6) == 0
				before := q.held
				for _, d := range q.pending[q.held:] {
					if sentBy[d.Addr/frameSize] == "" {
						t.Fatal("the test lost track")
					}
				}
				n, _ := q.SendFunc(1+rnd.Intn(12), func(i int, b []byte) int {
					if i == stop && fail {
						return len(b) + 1
					}
					if i == stop {
						return 0
					}
					return 60
				})
				held += q.held - before
				generated += n
				for _, d := range q.pending[len(q.pending)-n:] {
					sentBy[d.Addr/frameSize] = "SendFunc"
				}
			case 6:
				op = fmt.Sprintf("step %d, Complete", step)
				before, max := q.NumCompleted(), rnd.Intn(80)
				if n := q.Complete(max); n != min(max, before) || q.NumCompleted() != before-n {
					t.Fatalf("seed %d, %s: Complete(%d) dealt with %d of %d", seed, op, max, n, before)
				}
			case 7:
				op = fmt.Sprintf("step %d, Reclaim", step)
				reclaim(i, []int{0, 1, 5, 1 << 20}[rnd.Intn(4)])
			case 8:
				op = fmt.Sprintf("step %d, give back", step)
				for f := uint64(0); f < 2*txFrames+2*rxFrames; f++ {
					if d, has := caller[f]; has && rnd.Intn(3) == 0 {
						home(d)
					}
				}
				q.drain()
			}
			look()
		}

		// A closed queue gives back what it has.
		op = "at the end"
		for i, q := range txs {
			q.Close()
			reclaim(i, maxPending)
			look()
		}
		for f := uint64(0); f < 2*txFrames+2*rxFrames; f++ {
			if d, has := caller[f]; has {
				home(d)
			}
		}
		look()
		if a, b := txs[0].NumFreeFrames(), txs[1].NumFreeFrames(); a != txFrames || b != txFrames {
			t.Fatalf("seed %d: %d and %d frames at the end, want %d", seed, a, b, txFrames)
		}
	}
	for what, n := range map[string]int{"forwarded frames": forwarded, "SendFunc frames": generated,
		"short sends": short, "held frames": held, "SendFunc frames Reclaim kept": kept, "chains": chained} {
		if n == 0 {
			t.Errorf("the runs reached no %s", what)
		}
	}
}

// Held frames use up the pending list, and Reclaim makes room again.
func TestHeldFramesTakeUpRoom(t *testing.T) {
	r := testRegion(t, 32+maxPending, 2048)
	q, drain := socketTx(t, r, 0, 32, false)
	for next := 32; next < 32+maxPending; {
		if n := q.Transmit([]packetio.Desc{{Addr: uint64(next) * 2048, Len: 60}}); n == 1 {
			next++
		}
		drain()
	}
	if n := q.Complete(1 << 20); n != maxPending || q.NumCompleted() != 0 || q.NumFreeSlots() != 0 {
		t.Fatalf("dealt with %d, %d left, room for %d", n, q.NumCompleted(), q.NumFreeSlots())
	}
	if n, err := q.SendFunc(1, func(int, []byte) int { return 60 }); n != 0 || err != nil {
		t.Errorf("sent %d with no room: %v", n, err)
	}
	if back := q.Reclaim(10, nil); len(back) != 10 || back[0].Addr != 32*2048 || q.NumFreeSlots() != 10 {
		t.Errorf("%d came back and there is room for %d", len(back), q.NumFreeSlots())
	}
	if n, _ := q.SendFunc(1, func(int, []byte) int { return 60 }); n != 1 {
		t.Error("sent nothing with room for 10")
	}
}

func TestMixedUseDoesNotAllocate(t *testing.T) {
	r := testRegion(t, 128, 2048)
	q, drain := socketTx(t, r, 0, 64, false)
	ds := []packetio.Desc{{Addr: 100 * 2048, Len: 60}, {Addr: 101 * 2048, Len: 60}}
	out := make([]packetio.Desc, 0, 64)
	build := func(int, []byte) int { return 60 }
	if n := testing.AllocsPerRun(200, func() {
		q.Transmit(ds)
		q.SendFunc(8, build)
		out = q.Reclaim(64, out[:0])
		drain()
	}); n != 0 {
		t.Errorf("%v allocations a round", n)
	}
}

// A callback that sends with the same queue: both batches go out whole, and every
// frame comes back once.
func TestSendFuncInsideSendFunc(t *testing.T) {
	r := testRegion(t, 16, 2048)
	q, drain := socketTx(t, r, 0, 16, false)
	if n, err := q.SendFunc(8, func(int, []byte) int { return 60 }); n != 8 || err != nil {
		t.Fatalf("sent %d, %v", n, err)
	}
	drain()
	q.Complete(16)
	inner := 0
	n, err := q.SendFunc(4, func(i int, _ []byte) int {
		if i == 1 {
			inner, _ = q.SendFunc(4, func(int, []byte) int { return 60 })
		}
		return 60
	})
	drain()
	if n != 4 || inner != 4 || err != nil {
		t.Fatalf("sent %d, and %d inside, %v", n, inner, err)
	}
	q.Complete(16)
	seen := map[uint64]bool{}
	for _, a := range q.pool.Pop(16, nil) {
		seen[a] = true
	}
	if len(seen) != 16 || q.pool.Rejected() != 0 {
		t.Errorf("%d of 16 frames are back, %d refused", len(seen), q.pool.Rejected())
	}
}
