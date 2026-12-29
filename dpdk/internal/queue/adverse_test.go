package queue

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk/internal/mbuf"
	"github.com/atoonk/packetio/internal/pool"
)

// Drivers that do not keep to the rules. Each does what one of DPDK 23.11 does, or could.
// A queue may lose its frames to such a driver, and stop. It must never use a frame that
// the driver still has.

// numbered sends the packets with these numbers, one of the three ways, and says how many
// the queue took, and what is wrong with it.
var numbered = map[string]func(r *rig, q *Tx, nums []uint64) (int, error){
	"Transmit": func(r *rig, q *Tx, nums []uint64) (int, error) {
		ds := q.AllocOwn(len(nums))
		for i := range ds {
			binary.LittleEndian.PutUint64(r.region[ds[i].Addr:], nums[i])
			ds[i].Len = 60
		}
		n := q.Transmit(ds)
		q.Free(ds[n:])
		return n, q.Dead()
	},
	"SendFunc": func(r *rig, q *Tx, nums []uint64) (int, error) {
		return q.SendFunc(len(nums), func(i int, b []byte) int {
			binary.LittleEndian.PutUint64(b, nums[i])
			return 60
		})
	},
	"TransmitFrom": func(r *rig, q *Tx, nums []uint64) (int, error) {
		mem, from := make([]byte, 60*len(nums)), make([]packetio.Desc, len(nums))
		for i := range nums {
			binary.LittleEndian.PutUint64(mem[60*i:], nums[i])
			from[i] = packetio.Desc{Addr: uint64(60 * i), Len: 60}
		}
		return q.TransmitFrom(mem, from)
	},
}

func eachNumbered(t *testing.T, test func(t *testing.T, r *rig, q *Tx, send func(r *rig, q *Tx, nums []uint64) (int, error))) {
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		for name, send := range numbered {
			t.Run(name, func(t *testing.T) {
				r := build(t, 256)
				test(t, r, r.tx(t, poolA, 0, 256, 128), send)
			})
		}
	})
}

// failed checks what a call says that sent 16 packets when the driver broke the rules after
// the first known of them, on a queue that had counted before. Transmit keeps all the
// frames, and says so; the others say how many packets went. No frame is used again.
func failed(t *testing.T, r *rig, q *Tx, before, n, known int, err error, why string) {
	t.Helper()
	oneOwner(t, r, q)
	if !errors.Is(err, packetio.ErrQueueFailed) || !strings.Contains(err.Error(), why) || err != q.Dead() {
		t.Fatalf("sent %d with %v, and the queue says %v", n, err, q.Dead())
	}
	want := known
	if strings.HasSuffix(t.Name(), "/Transmit") {
		want = 16
	}
	if n != want {
		t.Errorf("%d of 16, want %d", n, want)
	}
	if s := &q.Stats; s.Packets.Load() != uint64(before+known) || s.Bytes.Load() != uint64(60*(before+known)) {
		t.Errorf("%d packets and %d bytes counted, want %d more than %d", s.Packets.Load(), s.Bytes.Load(), known, before)
	}
}

func (f *fakePMD) number(va uint64) uint64 { return binary.LittleEndian.Uint64(f.packet(va)) }

// oneOwner fails if a frame is free, or waits to be, while the driver has it. A frame that is
// in none of these places, or with the caller, it does not find: census does.
func oneOwner(t *testing.T, r *rig, q *Tx) {
	t.Helper()
	at := map[uint64]string{}
	put := func(place string, frame uint64) {
		if at[frame] != "" {
			t.Fatalf("the frame at %#x is in two places: %s and %s", frame, at[frame], place)
		}
		at[frame] = place
	}
	free := q.pool.Pop(q.pool.Len(), nil)
	for _, f := range free {
		put("the free list", f)
		q.pool.Push(f)
	}
	for _, va := range q.cfg.Returned.peek() {
		put("the returned ring", r.frameOf(va-r.regionVA))
	}
	for _, va := range r.pmd.holding {
		put("the driver", r.frameOf(va-r.regionVA))
	}
}

// Bonding deals a batch out to its members and moves what they refuse to the end.
func TestDriverThatDoesNotKeepToAPrefix(t *testing.T) {
	for name, refuses := range map[string]func(i int) bool{
		"every second": func(i int) bool { return i%2 == 1 },
		// Then only the last place has another packet than was put there.
		"the first":        func(i int) bool { return i == 0 },
		"the third":        func(i int) bool { return i == 2 },
		"the last but one": func(i int) bool { return i == 14 },
	} {
		t.Run(name, func(t *testing.T) { driverThatDoesNotKeepToAPrefix(t, refuses, 8) })
		// Then TransmitFrom takes the whole batch from what the driver has freed.
		t.Run(name+", all used again", func(t *testing.T) { driverThatDoesNotKeepToAPrefix(t, refuses, 0) })
	}
}

func driverThatDoesNotKeepToAPrefix(t *testing.T, refuses func(i int) bool, complete int) {
	eachNumbered(t, func(t *testing.T, r *rig, q *Tx, send func(*rig, *Tx, []uint64) (int, error)) {
		refusing, refused := false, 0
		r.pmd.adverse = func(mbufs []uint64) int {
			var rest []uint64
			n := 0
			for i, va := range mbufs {
				if refusing && refuses(i) {
					rest = append(rest, va)
					continue
				}
				mbufs[n] = va
				n++
			}
			copy(mbufs[n:], rest)
			refused = len(rest)
			r.pmd.holding = append(r.pmd.holding, mbufs[:n]...)
			return n
		}
		nums := make([]uint64, 16)
		for range 3 {
			if n, err := send(r, q, nums); n != len(nums) || err != nil {
				t.Fatalf("sent %d, %v", n, err)
			}
			r.pmd.release()
			q.Complete(complete) // leaves some for TransmitFrom to use again
		}
		refusing = true
		n, err := send(r, q, nums)
		failed(t, r, q, 3*16, n, 0, err, "out of the middle of a batch of 16")
		if out := len(r.pmd.holding) + refused + q.cfg.Returned.Len(); q.NumInFlight() != out {
			t.Errorf("%d in flight, want %d", q.NumInFlight(), out)
		}
		if n, err := send(r, q, nums); n != 0 || err == nil {
			t.Errorf("a queue that failed sent %d, %v", n, err)
		}
		r.pmd.release()
		oneOwner(t, r, q)
	})
}

// netvsc copies a small packet and frees it, may then find that there is no room to send
// what it has copied, and says it did not take the packet. Other drivers free what they do
// take at once, and that is fine.
func TestDriverThatFreesWhatItRefuses(t *testing.T) {
	t.Run("across the end of the ring", func(t *testing.T) { driverThatFreesWhatItRefuses(t, true) })
	driverThatFreesWhatItRefuses(t, false)
}

func driverThatFreesWhatItRefuses(t *testing.T, wrap bool) {
	eachNumbered(t, func(t *testing.T, r *rig, q *Tx, send func(*rig, *Tx, []uint64) (int, error)) {
		take, free := 0, false
		r.pmd.adverse = func(mbufs []uint64) int {
			for i, va := range mbufs {
				if i == take {
					if free {
						r.pmd.free(va)
					}
					return i
				}
				if i%4 == 0 { // too long to copy
					r.pmd.holding = append(r.pmd.holding, va)
				} else {
					r.pmd.free(va)
				}
			}
			return len(mbufs)
		}
		nums := make([]uint64, 16)
		for turn := range 300 {
			take = turn % 17
			if n, err := send(r, q, nums); n != take || err != nil {
				t.Fatalf("a driver that frees what it took: sent %d of %d, %v", n, take, err)
			}
			oneOwner(t, r, q)
			r.pmd.release()
			q.Complete(20)
		}
		if ring := q.cfg.Returned; wrap { // it frees four, the refused one last
			q.Complete(1 << 20)
			*ring.head, *ring.tail = uint32(ring.Cap()-2), uint32(ring.Cap()-2)
		}
		before := q.NumInFlight() - q.cfg.Returned.Len()
		take, free = 5, true
		sent := int(q.Stats.Packets.Load())
		n, err := send(r, q, nums)
		failed(t, r, q, sent, n, 5, err, "freed a packet of a batch of 16")
		if out := q.NumInFlight() - q.cfg.Returned.Len() - before; out < 16-4 {
			t.Errorf("%d more in flight, want all 16", out)
		}
		if n, err := send(r, q, nums); n != 0 || err == nil {
			t.Errorf("a queue that failed sent %d, %v", n, err)
		}
		r.pmd.release()
		q.Complete(1 << 20)
		oneOwner(t, r, q)
	})
}

// A driver that says it took more than there was. Nobody knows what it has.
func TestDriverThatTakesTooMany(t *testing.T) {
	eachNumbered(t, func(t *testing.T, r *rig, q *Tx, send func(*rig, *Tx, []uint64) (int, error)) {
		tooMany := false
		r.pmd.adverse = func(mbufs []uint64) int {
			r.pmd.holding = append(r.pmd.holding, mbufs...)
			if tooMany {
				return len(mbufs) + 1
			}
			return len(mbufs)
		}
		nums := make([]uint64, 16)
		send(r, q, nums)
		tooMany = true
		n, err := send(r, q, nums)
		failed(t, r, q, 16, n, 0, err, "took more packets than the 16 it was offered")
		if q.NumInFlight() != 32 {
			t.Errorf("%d in flight, want 32", q.NumInFlight())
		}
	})
}

// The same for a batch that was rearranged in a later call, when all goes through Go. The
// calls before it were taken whole.
func TestWhatIsKnownWhenALaterCallRearranges(t *testing.T) {
	for taken, known := range map[int]int{3: 0, 5: 5, 7: 5, 10: 10, 14: 10} {
		for name, send := range numbered {
			t.Run(fmt.Sprintf("%d taken/%s", taken, name), func(t *testing.T) {
				r := newRig(t, 64)
				q := r.tx(t, poolA, 0, 64, 64)
				q.cfg.Most = 5
				left := taken
				r.pmd.adverse = func(m []uint64) int {
					n := min(left, len(m))
					if left -= n; n < len(m) {
						m[3], m[4] = m[4], m[3]
					}
					return n
				}
				n, err := send(r, q, make([]uint64, 16))
				failed(t, r, q, 0, n, known, err, "out of the middle")
			})
		}
	}
}

// The driver frees a frame twice, and before the queue looks again another packet is sent. The
// number that came back is then a possible one. So the queue looks before each batch, after
// all code of the caller's has run.
func TestWhatTheCallbackSendsHidesNothing(t *testing.T) {
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		for name, send := range numbered {
			for _, csum := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s, checksums %v", name, csum), func(t *testing.T) {
					r := build(t, 64)
					q := r.txOffload(t, poolA, 0, 64, 16, csum, false)
					calls := 0
					r.pmd.adverse = func(m []uint64) int {
						if calls++; calls == 1 {
							r.pmd.free(m[0])
							r.pmd.free(m[0])
						}
						return len(m)
					}
					n, err := q.SendFunc(1, func(int, []byte) int {
						send(r, q, make([]uint64, 1))
						return 60
					})
					if n != 0 || !errors.Is(err, packetio.ErrQueueFailed) || calls != 1 || q.Stats.Packets.Load() != 1 {
						t.Errorf("sent %d in %d calls of the driver, %v", n, calls, err)
					}
					if ds := q.Alloc(2); len(ds) != 0 {
						t.Errorf("a failed queue gave %v", ds)
					}
				})
			}
		}
	})
}

// The same if the callback then ends the batch without a packet, or with a length that does
// not fit: there is no next batch in this call, and the queue still looks.
func TestWhatTheCallbackSendsIsLookedAtWithoutABatch(t *testing.T) {
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		for _, length := range []int{0, -1, 1 << 20} {
			for _, csum := range []bool{false, true} {
				for _, frees := range []int{1, 2} {
					r := build(t, 64)
					q := r.txOffload(t, poolA, 0, 64, 16, csum, false)
					r.pmd.adverse = func(m []uint64) int {
						for range frees {
							r.pmd.free(m[0])
						}
						return len(m)
					}
					n, err := q.SendFunc(2, func(int, []byte) int {
						q.SendFunc(1, sixty)
						return length
					})
					want := packetio.ErrBadLength
					if length == 0 {
						want = q.Dead()
					}
					if n != 0 || !errors.Is(err, want) || (q.dead.Load() != nil) != (frees > 1) {
						t.Errorf("length %d, checksums %v, freed %d times: %d, %v; the queue says %v", length, csum, frees, n, err, q.Dead())
					}
				}
			}
		}
	})
}

// The driver changes the batch it was given, so that the packet it took looks like one that it
// refused and freed. The checked build knows what it was offered.
func TestCheckedBuildKnowsWhatWasOffered(t *testing.T) {
	if !pool.Checked() {
		t.Skip("only the checked build knows which frames the driver has")
	}
	for _, reuse := range []bool{false, true} {
		eachNumbered(t, func(t *testing.T, r *rig, q *Tx, send func(*rig, *Tx, []uint64) (int, error)) {
			if reuse {
				r.pmd.adverse = freesAll(r)
				send(r, q, make([]uint64, 3))
			}
			r.pmd.adverse = func(m []uint64) int {
				m[0] = m[2]
				r.pmd.free(m[2])
				return 1
			}
			if _, err := send(r, q, make([]uint64, 3)); !errors.Is(err, packetio.ErrQueueFailed) {
				t.Errorf("used before: %v: %v", reuse, err)
			}
			if ds := q.Alloc(256); len(ds) != 0 {
				t.Errorf("a failed queue gave %d frames", len(ds))
			}
		})
	}
}

// freesAll is a driver that takes everything and frees it at once.
func freesAll(r *rig) func(m []uint64) int {
	return func(m []uint64) int {
		for _, va := range m {
			r.pmd.free(va)
		}
		return len(m)
	}
}

// A driver that has freed too much may have put the batch in another order as well. After that
// not everybody can look, so nothing of that call is known to be sent.
func TestWhatIsKnownWhenTooMuchWasFreed(t *testing.T) {
	for _, c := range []struct{ reuse, swap, refused bool }{
		{false, false, false}, {false, true, false}, {false, false, true}, {false, true, true},
		{true, false, false}, {true, true, false}, {true, false, true}, {true, true, true},
	} {
		eachNumbered(t, func(t *testing.T, r *rig, q *Tx, send func(*rig, *Tx, []uint64) (int, error)) {
			before := 0
			if c.reuse {
				r.pmd.adverse = freesAll(r)
				before, _ = send(r, q, make([]uint64, 16))
			}
			r.pmd.adverse = func(m []uint64) int {
				if c.swap {
					m[0], m[1] = m[1], m[0]
				}
				again := m[0]
				if c.refused { // a fault too, but after that one the packet taken would count
					again = m[1]
				}
				for range 2 + len(m) {
					r.pmd.free(again)
				}
				return 1
			}
			n, err := send(r, q, make([]uint64, 16))
			want := 0
			if strings.HasSuffix(t.Name(), "/Transmit") {
				want = 16 // none of them is the caller's any more
			}
			if n != want || !errors.Is(err, packetio.ErrQueueFailed) ||
				q.Stats.Packets.Load() != uint64(before) || q.Stats.Bytes.Load() != uint64(60*before) {
				t.Errorf("%+v: sent %d, %v, counted %d packets and %d bytes, want %d", c, n, err,
					q.Stats.Packets.Load(), q.Stats.Bytes.Load(), before)
			}
		})
	}
}

// A buffer can come back in a call that receives nothing, although the driver had none.
func TestAnEmptyReceiveLooksToo(t *testing.T) {
	for name, receive := range map[string]func(q *Rx) int{
		"Receive": func(q *Rx) int { return len(q.Receive(32)) },
		"ReceiveInto": func(q *Rx) int {
			n, _, _ := q.ReceiveInto(make([]byte, 64*32), rooms(32, 64))
			return n
		},
	} {
		for _, free := range []int{0, 1} {
			eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
				r := build(t, 64)
				q := r.rx(t, poolA, 0, 64, 32)
				q.Fill(32)
				va := q.cfg.Supply.peek()[0]
				q.cfg.PMD = freeingPMD{r.pmd, va, free}
				n := receive(q)
				if err := q.Dead(); n != 0 || (err != nil) != (free > 0) {
					t.Errorf("%s, %d came back: %d packets, %v", name, free, n, err)
				}
			})
		}
	}
}

// freeingPMD receives nothing, and gives back a buffer that is still in the supply.
type freeingPMD struct {
	*fakePMD
	va uint64
	n  int
}

func (p freeingPMD) RxBurst([]uint64) int {
	mbuf.PrepareTx(p.region, int(p.va-p.regionVA), poolA, uint16(p.l.Headroom), 60)
	for range p.n {
		p.free(p.va)
	}
	return 0
}

// rooms is n entries of size bytes, one behind the other.
func rooms(n, size int) []packetio.Desc {
	into := make([]packetio.Desc, n)
	for i := range into {
		into[i] = packetio.Desc{Addr: uint64(i * size), Len: uint32(size)}
	}
	return into
}

// A full ring is counted, whichever way the batch would have gone.
func TestTheCallbackFillsTheRing(t *testing.T) {
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		for _, csum := range []bool{false, true} {
			r := build(t, 64)
			q := r.txOffload(t, poolA, 0, 64, 8, csum, false)
			full := uint64(0)
			n, err := q.SendFunc(1, func(int, []byte) int {
				for q.roomForOwn(0) > 0 {
					q.SendFunc(8, sixty)
				}
				full = q.Stats.RingFull.Load()
				return 60
			})
			if n != 0 || err != nil || q.Stats.RingFull.Load() != full+1 {
				t.Errorf("checksums %v: sent %d, %v, and the ring was full %d times, want %d",
					csum, n, err, q.Stats.RingFull.Load(), full+1)
			}
		}
	})
}

// Of several hardware queues behind one TxQueue the first that fails says why, for all.
func TestJoinedQueuesHaveOneError(t *testing.T) {
	r := newRig(t, 64)
	a, b := r.tx(t, poolA, 0, 32, 8), r.tx(t, poolB, 32, 32, 8)
	Join([]*Tx{a, b})
	b.fail(errFreedMore)
	first := b.Dead()
	if a.Dead() != nil {
		t.Error("the other one has not failed")
	}
	a.fail(errOverflow)
	if a.Dead() != first || b.Dead() != first {
		t.Errorf("%v and %v, want %v", a.Dead(), b.Dead(), first)
	}
}

// A driver may want to be asked for a multiple of eight, so it is, and the rest waits for the
// next call.
func TestReceiveIntoAsksForAGroup(t *testing.T) {
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		for entries, want := range map[int]int{8: 8, 9: 8, 15: 8, 16: 16, 31: 24, 32: 32, 33: 32, 39: 32, 40: 40, 64: 64, 71: 64, 72: 72} {
			r := build(t, 128)
			q := r.rx(t, poolA, 0, 128, 128)
			receivedInC = 0
			for range 100 {
				r.pmd.deliver(make([]byte, 60))
			}
			mem, into := make([]byte, 64*entries), make([]packetio.Desc, entries)
			for i := range into {
				into[i] = packetio.Desc{Addr: uint64(64 * i), Len: 64}
			}
			if n, _, err := q.ReceiveInto(mem, into); n != want || err != nil {
				t.Errorf("%d entries: %d packets, %v; want %d", entries, n, err, want)
			}
			if n := len(q.Receive(entries)); n != min(want, 100-want) {
				t.Errorf("Receive(%d) after that: %d packets; want %d", entries, n, min(want, 100-want))
			}
			if inC := strings.HasSuffix(t.Name(), "/C"); inC != (receivedInC > 0) {
				t.Errorf("%d calls into C", receivedInC)
			}
		}
	})
}

// And one that says it received more than it was asked for. Nothing it brought is used, also
// not what came before that in the same call.
func TestDriverThatGivesTooMany(t *testing.T) {
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		for _, before := range []int{0, 32} {
			for _, into := range []bool{false, true} {
				if !into && before > 0 {
					continue
				}
				r := build(t, 128)
				q := r.rx(t, poolA, 0, 128, 128)
				q.Fill(128)
				r.pmd.tooMany = true
				for range before {
					r.pmd.deliver(make([]byte, 60))
				}
				n := 0
				if into {
					mem, to := make([]byte, 64*64), make([]packetio.Desc, 64)
					for i := range to {
						to[i] = packetio.Desc{Addr: uint64(64 * i), Len: 64}
					}
					var err error
					if n, _, err = q.ReceiveInto(mem, to); err == nil {
						t.Error("no error")
					}
				} else {
					n = len(q.Receive(64))
				}
				if err := q.Dead(); n != 0 || !errors.Is(err, packetio.ErrQueueFailed) || !strings.Contains(err.Error(), "more packets than it was asked for") {
					t.Errorf("into %v: %d packets, and the queue says %v; want %d", into, n, err, 0)
				}
			}
		}
	})
}

// A driver that frees more than it has been given is found out when that is more than
// what is out.
func TestDriverThatFreesTwice(t *testing.T) {
	eachNumbered(t, func(t *testing.T, r *rig, q *Tx, send func(*rig, *Tx, []uint64) (int, error)) {
		r.pmd.adverse = func(mbufs []uint64) int {
			r.pmd.holding = append(r.pmd.holding, mbufs...)
			return len(mbufs)
		}
		q.cfg.Name = "transmit queue 2 of DPDK port 1 (net_x)"
		send(r, q, make([]uint64, 8))
		r.pmd.free(r.pmd.holding[3])
		r.pmd.release()
		q.Complete(1 << 20)
		const want = "transmit queue 2 of DPDK port 1 (net_x): the driver freed more frames than it was given, or two goroutines used the queue at once. Close the device and open it again"
		if err := q.Dead(); !errors.Is(err, packetio.ErrQueueFailed) || !strings.HasSuffix(err.Error(), want) {
			t.Fatalf("the queue says %v", err)
		}
		if n, err := send(r, q, make([]uint64, 8)); n != 0 || err == nil {
			t.Errorf("a queue that failed sent %d, %v", n, err)
		}
	})
}

// The checked build also finds what leaves the count right: a frame that is freed twice
// while another is kept, and a freed one that is not the first of those refused.
func TestDriverThatFreesWhatItDoesNotHave(t *testing.T) {
	if !pool.Checked() {
		t.Skip("only the checked build looks: run with -tags packetio_checked")
	}
	for name, adverse := range map[string]func(p *fakePMD, mbufs []uint64) int{
		"twice": func(p *fakePMD, mbufs []uint64) int {
			p.free(mbufs[0])
			p.free(mbufs[0])
			return len(mbufs)
		},
		"a later refused one": func(p *fakePMD, mbufs []uint64) int {
			p.free(mbufs[len(mbufs)-1])
			return 1
		},
	} {
		t.Run(name, func(t *testing.T) {
			eachNumbered(t, func(t *testing.T, r *rig, q *Tx, send func(*rig, *Tx, []uint64) (int, error)) {
				r.pmd.adverse = func(mbufs []uint64) int {
					r.pmd.free(mbufs[0])
					return len(mbufs)
				}
				for range 3 { // so that TransmitFrom has some to use again
					if _, err := send(r, q, make([]uint64, 1)); err != nil {
						t.Fatal(err)
					}
				}
				r.pmd.adverse = func(mbufs []uint64) int { return adverse(r.pmd, mbufs) }
				n, err := send(r, q, make([]uint64, 4))
				if n == 0 || (err != nil) != (name == "a later refused one") {
					t.Fatalf("sent %d, %v", n, err)
				}
				n, err = send(r, q, make([]uint64, 4))
				if name := t.Name(); strings.HasSuffix(name, "/Transmit") && err == nil {
					q.Complete(1 << 20) // which Transmit leaves to the caller
					n, err = send(r, q, make([]uint64, 4))
				}
				if n != 0 || err == nil || !strings.Contains(err.Error(), "freed a frame that it did not have") {
					t.Errorf("sent %d, %v", n, err)
				}
			})
		})
	}
}

// The second time may be after the frame was taken back, in each of the ways it can be.
func TestDriverThatFreesAFrameAgainLater(t *testing.T) {
	if !pool.Checked() {
		t.Skip("only the checked build looks: run with -tags packetio_checked")
	}
	for name, back := range map[string]func(r *rig, q *Tx) error{
		"Complete": func(_ *rig, q *Tx) error { q.Complete(1); return q.Dead() },
		"Reclaim":  func(_ *rig, q *Tx) error { q.Reclaim(1, nil); return q.Dead() },
		"TransmitFrom": func(r *rig, q *Tx) error {
			r.pmd.adverse = func([]uint64) int { return 0 } // it is refused, and then free
			_, err := numbered["TransmitFrom"](r, q, make([]uint64, 1))
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
				r := build(t, 64)
				q := r.tx(t, poolA, 0, 64, 64)
				var first uint64
				r.pmd.adverse = func(mbufs []uint64) int {
					first = mbufs[0]
					return len(mbufs)
				}
				if n, err := numbered["SendFunc"](r, q, make([]uint64, 4)); n != 4 || err != nil {
					t.Fatalf("sent %d, %v", n, err)
				}
				r.pmd.free(first)
				if err := back(r, q); err != nil {
					t.Fatal(err)
				}
				r.pmd.free(first)
				q.Complete(1)
				if err := q.Dead(); err == nil || !strings.Contains(err.Error(), "freed a frame that it did not have") {
					t.Errorf("the queue says %v", err)
				}
			})
		})
	}
}

// The same with frames of another queue: received ones that are forwarded, and those of a
// ring joined to this one. The caller of Reclaim must not get one twice.
func TestDriverThatFreesABorrowedFrameTwice(t *testing.T) {
	if !pool.Checked() {
		t.Skip("only the checked build looks: run with -tags packetio_checked")
	}
	for from, borrow := range map[string]func(t *testing.T, r *rig, q *Tx) []packetio.Desc{
		"receive queue": func(t *testing.T, r *rig, _ *Tx) []packetio.Desc {
			rx := r.rx(t, poolB, 64, 64, 32)
			rx.Fill(32)
			for range 4 {
				r.pmd.deliver(make([]byte, 60))
			}
			return rx.Receive(4)
		},
		"joined ring": func(t *testing.T, r *rig, q *Tx) []packetio.Desc {
			other := r.tx(t, poolB, 64, 64, 32)
			Join([]*Tx{q, other})
			ds := other.AllocOwn(4)
			for i := range ds {
				ds[i].Len = 60
			}
			return ds
		},
	} {
		for what, adverse := range map[string]struct {
			took  int // of 4
			frees [][]int
		}{
			"twice":               {4, [][]int{{0, 0}}},
			"again later":         {4, [][]int{{0}, {0}}},
			"a later refused one": {1, [][]int{{3}}},
		} {
			for how, back := range map[string]func(q *Tx) int{
				"Complete": func(q *Tx) int { return q.Complete(8) },
				"Reclaim":  func(q *Tx) int { _, n := q.Reclaim(8, nil); return n },
			} {
				t.Run(from+"/"+what+"/"+how, func(t *testing.T) {
					eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
						r := build(t, 128)
						q := r.tx(t, poolA, 0, 64, 32)
						ds := borrow(t, r, q)
						var out []uint64
						r.pmd.adverse = func(mbufs []uint64) int {
							out = append(out, mbufs...)
							return adverse.took
						}
						if n := q.Transmit(ds); len(ds) != 4 || n != adverse.took {
							t.Fatalf("sent %d of %d", n, len(ds))
						}
						for i, frees := range adverse.frees {
							if err := q.Dead(); err != nil {
								t.Fatal(err)
							}
							for _, k := range frees {
								r.pmd.free(out[k])
							}
							want := 0
							if i < len(adverse.frees)-1 {
								want = 1
							}
							if n := back(q); n != want {
								t.Errorf("%d frames came back, want %d", n, want)
							}
						}
						if err := q.Dead(); err == nil || !strings.Contains(err.Error(), "freed a frame that it did not have") {
							t.Errorf("the queue says %v", err)
						}
					})
				})
			}
		}
	}
}

// Workers that receive and send on different threads, with cards that are full for long,
// then have nothing to do, then are full again: every packet arrives once and in order,
// and at the end every frame is back where it belongs.
func TestFullIdleFullWithWorkers(t *testing.T) {
	const queues, frames, depth = 3, 192, 64
	total := uint64(30000)
	if testing.Short() {
		total /= 10
	}
	// With C the port is shared by all queues, and it is not safe for threads.
	r := newRig(t, 2*queues*frames)
	type pair struct {
		rx      *Rx
		tx      *Tx
		in, out *fakePMD
		descs   chan []packetio.Desc
		back    chan []packetio.Desc // the frames of what was sent
		done    chan struct{}
		want    uint64
		sent    atomic.Uint64
	}
	var ps []*pair
	for i := range queues {
		p := &pair{descs: make(chan []packetio.Desc, 4), back: make(chan []packetio.Desc, frames), done: make(chan struct{})}
		// A driver for each direction, as each has its own thread.
		p.in, p.out = newFakePMD(r.region, r.regionVA, r.l), newFakePMD(r.region, r.regionVA, r.l)
		r.pmd = p.in
		p.rx = r.rxSupply(t, poolA+uint64(2*i)<<20, 2*i*frames, frames, depth, 256)
		r.pmd = p.out
		p.tx = r.tx(t, poolA+uint64(2*i+1)<<20, (2*i+1)*frames, frames, depth)
		p.out.ring = txRing{depth, []freeing{onRequest, whenLow, whenShort}[i]}
		p.in.returned = map[uint64]*Ring{poolA + uint64(2*i)<<20: p.rx.cfg.Returned}
		ps = append(ps, p)
	}
	fail := make(chan string, 2*queues)
	for i, p := range ps {
		go func() { // receives, and hands the frames over
			defer close(p.descs)
			rnd := rand.New(rand.NewSource(int64(i)))
			var kept []packetio.Desc
			for next := uint64(0); next < total || len(p.in.pending) > 0; {
				for next < total && len(p.in.pending) < 64 {
					b := make([]byte, 60)
					binary.LittleEndian.PutUint64(b, next)
					p.in.deliver(b)
					next++
				}
				for len(p.back) > 0 {
					p.rx.Recycle(<-p.back)
				}
				p.rx.Fill(p.rx.NumFreeFillSlots())
				kept = append(kept[:0], p.rx.Receive(1+rnd.Intn(32))...)
				if len(kept) > 0 {
					p.descs <- append([]packetio.Desc(nil), kept...)
				} else {
					runtime.Gosched()
				}
				if p.rx.Dead() != nil {
					fail <- p.rx.Dead().Error()
					return
				}
			}
		}()
		go func() { // sends what it is handed, and gives the frames back
			defer close(p.done)
			rnd := rand.New(rand.NewSource(int64(100 + i)))
			turn := 0
			step := func() bool {
				turn++
				switch phase := turn / 500 % 3; {
				case phase == 0 && turn%50 != 0: // full: next to nothing leaves
				default:
					p.out.finish(rnd.Intn(depth))
				}
				if back, _ := p.tx.Reclaim(1<<20, nil); len(back) > 0 {
					p.back <- back
				}
				if p.tx.Dead() != nil {
					fail <- p.tx.Dead().Error()
					return false
				}
				return true
			}
			for ds := range p.descs {
				for len(ds) > 0 {
					n := p.tx.Transmit(ds)
					for _, va := range p.out.holding[len(p.out.holding)-n:] {
						if num := p.out.number(va); num != p.want {
							fail <- "a packet is missing, doubled or out of order"
							return
						}
						p.want++
					}
					p.sent.Add(uint64(n))
					ds = ds[n:]
					if n == 0 {
						if !step() {
							return
						}
					}
				}
				if !step() {
					return
				}
			}
		}()
	}
	for i, p := range ps {
		select {
		case <-p.done:
		case msg := <-fail:
			t.Fatal(msg)
		case <-time.After(60 * time.Second):
			t.Fatalf("queue %d stopped after %d of %d packets", i, p.sent.Load(), total)
		}
	}
	select {
	case msg := <-fail:
		t.Fatal(msg)
	default:
	}
	for i, p := range ps {
		if n := p.sent.Load(); n != total {
			t.Errorf("queue %d sent %d of %d", i, n, total)
		}
		p.out.stop()
		p.in.stop()
		back, _ := p.tx.Reclaim(1<<20, nil)
		p.rx.Recycle(back)
		for len(p.back) > 0 {
			p.rx.Recycle(<-p.back)
		}
		p.rx.DrainReturned()
		if got := p.rx.NumFreeFrames() + p.rx.cfg.Supply.Len(); got != frames || p.tx.NumFreeFrames() != frames || p.tx.NumInFlight() != 0 {
			t.Errorf("queue %d: %d of %d receive frames and %d of %d others are back, %d in flight",
				i, got, frames, p.tx.NumFreeFrames(), frames, p.tx.NumInFlight())
		}
	}
}

// Frames that are free when ReceiveInto begins go to the driver, wherever they wait. A
// caller that never calls Fill has no other way to get them there.
func TestReceiveIntoGivesTheDriverWhatIsFree(t *testing.T) {
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		r := build(t, 64)
		q := r.rx(t, poolA, 0, 64, 64)
		if q.NumFreeFrames() != 64 || q.cfg.Returned.Len() != 0 {
			t.Fatal("the frames of a new queue are not all in its pool")
		}
		mem, into := make([]byte, 2048), []packetio.Desc{{Addr: 0, Len: 2048}}
		if n, _, err := q.ReceiveInto(mem, into); n != 0 || err != nil {
			t.Fatal(n, err)
		}
		if q.NumFreeFrames() != 0 || q.cfg.Supply.Len() != 64 {
			t.Errorf("%d frames are still free, and the driver can have %d", q.NumFreeFrames(), q.cfg.Supply.Len())
		}
	})
}

// bulkPMD takes 64 buffers whenever it looks, and frees those that no packet needs. With fewer
// in the supply it receives nothing. net_memif and net_vhost do the same with 32 at most, so
// this is the stricter test.
type bulkPMD struct {
	*fakePMD
	q       *Rx
	waiting int
	// In each call there are as many packets of three buffers besides, and as many that do
	// not fit in theirs.
	chains, wrong int
}

func (p *bulkPMD) RxBurst(out []uint64) int {
	var bulk [64]uint64
	if !p.q.cfg.Supply.PopBulk(bulk[:], len(bulk)) {
		return 0
	}
	for _, va := range bulk {
		mbuf.PrepareTx(p.region, int(va-p.regionVA), poolA, uint16(p.l.Headroom), 60)
	}
	left, n := bulk[:], 0
	take := func() int {
		out[n] = left[0]
		n, left = n+1, left[1:]
		return int(out[n-1] - p.regionVA)
	}
	for range p.chains {
		head := take()
		mbuf.SetNbSegs(p.region, head, 3)
		mbuf.SetNext(p.region, head, left[0])
		mbuf.SetNext(p.region, int(left[0]-p.regionVA), left[1])
		left = left[2:]
	}
	for p.waiting > 0 && n < len(out)-p.wrong {
		take()
		p.waiting--
	}
	for range p.wrong {
		mbuf.PrepareTx(p.region, take(), poolA, uint16(p.l.Headroom), 5000)
	}
	for _, va := range left {
		p.free(va)
	}
	return n
}

// Buffers that the driver gave back unused go to it again, also if the caller only waits
// after that. A caller of ReceiveInto need not call Fill.
func TestUnusedBuffersGoBackToTheDriver(t *testing.T) {
	into := func(q *Rx) int {
		n, _, _ := q.ReceiveInto(make([]byte, 64*64), rooms(64, 64))
		return n
	}
	wait := func(q *Rx) int { return len(q.ReceiveApart(64)) } // Poll
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		for name, then := range map[string]func(*Rx) int{"ReceiveInto": into, "Poll": wait} {
			for _, first := range []int{0, 1, 5} {
				r := build(t, 72)
				q := r.rx(t, poolA, 0, 72, 64)
				p := &bulkPMD{fakePMD: r.pmd, q: q, waiting: first}
				q.cfg.PMD = p
				if n := into(q); n != first {
					t.Fatalf("%d of %d packets", n, first)
				}
				if n, has := q.cfg.Returned.Len(), q.cfg.Supply.Len(); n != 0 || has != 72 {
					t.Errorf("after %d packets %d buffers wait, and the driver can have %d of 72", first, n, has)
				}
				for range 3 {
					then(q)
				}
				p.waiting = 1
				if n := then(q) + then(q); n != 1 || q.Dead() != nil {
					t.Errorf("%s after %d packets: %d, %v; the driver can have %d of %d buffers, and %d wait to go back",
						name, first, n, q.Dead(), q.cfg.Supply.Len(), q.NumOutstanding(), q.cfg.Returned.Len())
				}
			}
		}
	})
}

// The buffers of packets that the queue drops go to the driver again when the call has no
// other packet, because a caller who only waits never calls Fill. Frames that the caller has
// not given to the driver stay free.
func TestBuffersOfDroppedPacketsGoBackToTheDriver(t *testing.T) {
	ways := map[string]func(*Rx) int{
		"Receive": func(q *Rx) int { return len(q.Receive(64)) },
		"Poll":    func(q *Rx) int { return len(q.ReceiveApart(64)) },
	}
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		for name, receive := range ways {
			r := build(t, 128)
			q := r.rx(t, poolA, 0, 128, 128)
			q.Fill(100)
			r.pmd.chained = true
			for i := range 20 {
				for range 16 { // of two or three buffers each
					r.pmd.deliver(make([]byte, 64))
				}
				if n := receive(q); n != 0 || q.Stats.Chained.Load() != uint64(16*(i+1)) {
					t.Fatalf("%s: burst %d delivered %d, and %d chained packets were dropped", name, i, n, q.Stats.Chained.Load())
				}
			}
			if n := q.Stats.Chained.Load(); n != 320 || q.NumOutstanding() != 100 || q.NumFreeFrames() != 28 {
				t.Errorf("%s: dropped %d of 320 packets, the driver has %d of 100 buffers, and %d are free",
					name, n, q.NumOutstanding(), q.NumFreeFrames())
			}
			r.pmd.chained = false
			r.pmd.deliver(make([]byte, 64))
			if n := receive(q); n != 1 || q.Dead() != nil {
				t.Errorf("%s: received %d of the packet behind them, %v", name, n, q.Dead())
			}
		}
	})
}

// The buffers of a dropped packet go to the driver again also when the call has another one.
// Frames that the caller has not given to the driver stay free.
func TestBuffersOfADroppedPacketBesideAnotherGoBack(t *testing.T) {
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		for name, receive := range map[string]func(*Rx, int) []packetio.Desc{"Receive": (*Rx).Receive, "Poll": (*Rx).ReceiveApart} {
			r := build(t, 100)
			q := r.rx(t, poolA, 0, 100, 64)
			q.Fill(90)
			r.pmd.chainEvery = 2 // the first of these, which has two buffers
			r.pmd.deliver(make([]byte, 64), binary.LittleEndian.AppendUint64(nil, 1))
			got := receive(q, 64)
			if has, free := q.NumOutstanding(), q.NumFreeFrames(); len(got) != 1 || q.Stats.Chained.Load() != 1 || has != 89 || free != 10 {
				t.Errorf("%s: %d packets and %d dropped, the driver has %d buffers, want 89, and %d are free, want 10",
					name, len(got), q.Stats.Chained.Load(), has, free)
			}
		}
	})
}

// A caller gives the driver 100 of 256 frames, and later as many as it has recycled. Whatever
// the queue drops and the driver does not use, the driver has 100 after each round.
func TestFramesTheCallerNeverSawAreTheDriversAgain(t *testing.T) {
	const given = 100
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		for name, receive := range map[string]func(*Rx, int) []packetio.Desc{"Receive": (*Rx).Receive, "Poll": (*Rx).ReceiveApart} {
			r := build(t, 256)
			q := r.rx(t, poolA, 0, 256, 64)
			q.Fill(given)
			p := &bulkPMD{fakePMD: r.pmd, q: q}
			q.cfg.PMD = p
			rnd := rand.New(rand.NewSource(1))
			good, received := 0, 0
			for round := range 200 {
				recycled := 0
				for range 1 + rnd.Intn(3) {
					more := rnd.Intn(4)
					good += more
					p.waiting += more // some may wait since the last call
					p.chains, p.wrong = rnd.Intn(4), rnd.Intn(4)
					got := receive(q, 64)
					recycled += len(got)
					q.Recycle(got)
				}
				received += recycled
				if n := q.Fill(recycled); n != recycled {
					t.Fatalf("%s, round %d: filled %d of %d", name, round, n, recycled)
				}
				if has, free := q.cfg.Supply.Len(), q.NumFreeFrames(); has != given || q.NumOutstanding() != given || free != 256-given || q.Dead() != nil {
					t.Fatalf("%s, round %d: the driver can have %d buffers and has %d, want %d, and %d are free, %v",
						name, round, has, q.NumOutstanding(), given, free, q.Dead())
				}
			}
			if received+p.waiting != good || q.Stats.Chained.Load() == 0 || q.Stats.BadLen.Load() == 0 {
				t.Errorf("%s: %d of %d packets, %d chains and %d with a wrong length dropped",
					name, received, good, q.Stats.Chained.Load(), q.Stats.BadLen.Load())
			}
		}
	})
}

// After an empty receive the driver gets as many buffers again as came back, and not the
// ones that the caller has not given it.
func TestAnEmptyReceiveGivesNoMoreThanCameBack(t *testing.T) {
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		for name, receive := range map[string]func(*Rx, int) []packetio.Desc{"Receive": (*Rx).Receive, "Poll": (*Rx).ReceiveApart} {
			r := build(t, 100)
			q := r.rx(t, poolA, 0, 100, 64)
			q.Fill(72)
			q.cfg.PMD = &bulkPMD{fakePMD: r.pmd, q: q}
			for range 3 {
				got := receive(q, 64)
				if has, free := q.cfg.Supply.Len(), q.NumFreeFrames(); len(got) != 0 || has != 72 || free != 28 {
					t.Errorf("%s: %d packets, the driver can have %d of 72 buffers, and %d are free, want 28", name, len(got), has, free)
				}
			}
		}
	})
}

// A program that fills only now and then still finds the next packet by waiting, also with a
// driver that takes far more buffers than it needs, whether it fills all that is free or as
// many as it has recycled.
func TestSeveralReceivesBetweenFills(t *testing.T) {
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		for _, frames := range []int{72, 128, 256, 2048} {
			for _, max := range []int{64, 1024} {
				for _, receives := range []int{1, 2, 8, 32} {
					for name, fill := range map[string]func(q *Rx, recycled int){
						"all":      func(q *Rx, _ int) { q.Fill(q.NumFreeFillSlots()) },
						"recycled": func(q *Rx, recycled int) { q.Fill(recycled) },
					} {
						r := build(t, frames)
						q := r.rxSupply(t, poolA, 0, frames, max, 2048)
						p := &bulkPMD{fakePMD: r.pmd, q: q}
						q.cfg.PMD = p
						q.Fill(frames)
						at := fmt.Sprintf("%d frames, %d at a time, %d receives, then fill %s", frames, max, receives, name)
						for round := range 40 {
							recycled := 0
							for range receives {
								p.waiting = 1
								d := q.Receive(max)
								recycled += len(d)
								q.Recycle(d)
							}
							fill(q, recycled)
							p.waiting = 1
							found := 0
							for range 3 { // Poll
								d := q.ReceiveApart(64)
								found += len(d)
								q.Recycle(d)
								q.Fill(len(d))
							}
							if found != 1 || q.Dead() != nil {
								t.Fatalf("%s: %d packets found in round %d, the driver can have %d buffers and %d are free, %v",
									at, found, round, q.cfg.Supply.Len(), q.NumFreeFrames(), q.Dead())
							}
							if n := q.NumFreeFrames() + q.NumOutstanding(); n != frames {
								t.Fatalf("%s: %d frames", at, n)
							}
						}
					}
				}
			}
		}
	})
}

// Fill gives the driver n free buffers and all those it has given back, and says how many of
// the n there were.
func TestFillAddsWhatCameBack(t *testing.T) {
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		for _, back := range []int{0, 1, 40} {
			for _, free := range []int{0, 10} {
				for _, n := range []int{-1, 0, 1, 10, 30, 1 << 62} {
					r := build(t, 100)
					q := r.rx(t, poolA, 0, 100, 64)
					q.Fill(100 - free)
					vas := make([]uint64, back)
					q.cfg.Supply.PopBulk(vas, back)
					q.cfg.Returned.Push(vas)
					fresh := max(0, min(n, free))
					got, want := q.Fill(n), max(0, min(n, free+back))
					if has := q.cfg.Supply.Len(); got != want || has != 100-free+fresh || q.NumFreeFrames() != free-fresh || q.NumOutstanding() != has {
						t.Errorf("Fill(%d) with %d free and %d given back: %d, want %d; the driver can have %d, %d are free, %d out",
							n, free, back, got, want, has, q.NumFreeFrames(), q.NumOutstanding())
					}
				}
			}
		}
	})
}
