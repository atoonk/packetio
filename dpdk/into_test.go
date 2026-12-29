//go:build linux && cgo && dpdk && (amd64 || arm64)

package dpdk

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk/internal/burst"
	"github.com/atoonk/packetio/dpdk/internal/burst/fakeport"
	"github.com/atoonk/packetio/dpdk/internal/eal"
	"github.com/atoonk/packetio/dpdk/internal/mbuf"
	"github.com/atoonk/packetio/dpdk/internal/queue"
	"github.com/atoonk/packetio/internal/pool"
)

// fakeRx is an RxQueue with a real mempool and the C loops over a pretend driver,
// whose packets are numbered.
type fakeRx struct {
	t    *testing.T
	rnd  *rand.Rand
	m    *eal.Mempool
	q    *RxQueue
	wait []uint64 // arrived and not taken
	lens []int    // of every packet that ever arrived; the index is its number
	next int      // the number of the packet the program gets next
}

const fakeFrames, fakeDepth = 200, 64

// The frames before and after them are another queue's.
const fakeFirst = 3

func newFakeRx(t *testing.T, stride int) *fakeRx {
	t.Helper()
	if os.Geteuid() != 0 || os.Getenv("PACKETIO_DPDK_DEV") != "" {
		t.Skip("needs root, and an environment without hugepages")
	}
	if err := eal.Init(eal.Args{NoHuge: true, Memory: 256}); err != nil {
		t.Skip(err)
	}
	fakeport.Install()
	l := mbuf.Layout{FrameSize: stride &^ 1023, Stride: stride, ObjHeader: mempoolHeader, MbufSize: mbuf.Size, Headroom: mbuf.Headroom}
	r, err := eal.ReserveRegion("pio_into", (fakeFrames+2*fakeFirst)*stride, l.FrameSize, -1)
	if err != nil {
		t.Fatal(err)
	}
	m, err := eal.NewMempool("piointo", r, l, fakeFirst, fakeFrames, 256, -1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { fakeport.Give(nil); fakeport.Group(1); fakeport.BurstMax(1 << 15); m.Free(); r.Free() })
	d := &Device{layout: l, region: r}
	d.view = region{r.Bytes, pool.NewSpacing(stride), uint64(l.FrameSize), fakeFrames + 2*fakeFirst}
	supply, at := m.Supply.Raw()
	_, returned := m.Returned.Raw()
	rx, err := queue.NewRx(queue.Config{Region: r.Bytes, RegionVA: r.VA, Layout: l, PoolVA: m.VA,
		FirstFrame: fakeFirst, Frames: fakeFrames, Depth: fakeDepth, Supply: m.Supply, Returned: m.Returned, SupplyResets: true, PMD: &shortDriver{},
		Receiver: burst.NewRx(fakeport.Port(), 0, r.VA, fakeFirst*stride, fakeFrames*stride, l),
		Into:     burst.NewRxInto(fakeport.Port(), 0, r.VA+uint64(fakeFirst*stride), fakeFrames*stride, l, supply, at, returned)})
	if err != nil {
		t.Fatal(err)
	}
	q := wrapRx(d, rx, m, 0)
	q.pinOnce.Do(func() {})
	q.Fill(fakeFrames)
	return &fakeRx{t: t, rnd: rand.New(rand.NewSource(5)), m: m, q: q}
}

// arrive has up to n packets arrive, as many as the driver has buffers for.
func (x *fakeRx) arrive(n int) {
	n = min(n, x.m.Supply.Len())
	if n > 0 {
		vas, _ := x.m.Take(n)
		for _, va := range vas {
			length := 20 + x.rnd.Intn(200)
			at := int(va - x.q.dev.region.VA)
			mbuf.PrepareTx(x.q.dev.region.Bytes, at, x.m.VA, mbuf.Headroom, uint32(length))
			fill(x.q.dev.region.Bytes[at+mbuf.Size+mbuf.Headroom:][:length], len(x.lens))
			x.lens = append(x.lens, length)
		}
		x.wait = append(x.wait, vas...)
	}
	fakeport.Give(x.wait)
}

func fill(b []byte, number int) {
	for i := range b {
		b[i] = byte(number + i*(1+number>>8))
	}
}

// check compares a packet with the next one that arrived.
func (x *fakeRx) check(b []byte) {
	x.t.Helper()
	if x.next >= len(x.lens) {
		x.t.Fatalf("packet %d never arrived", x.next)
	}
	want := make([]byte, x.lens[x.next])
	fill(want, x.next)
	if !slices.Equal(b, want) {
		x.t.Fatalf("packet %d of %d bytes came as\n% x, want\n% x", x.next, len(want), b, want)
	}
	x.next++
}

// Every way to receive takes turns on one queue, with every number of entries, and
// a driver that gives packets only in groups. The program gets each packet once, in
// order, as long as any wait.
func TestReceiveIntoTakesTurnsWithReceive(t *testing.T) {
	strides := []int{2048}
	if mempoolHeader == 64 {
		strides = append(strides, 2112)
	}
	for _, stride := range strides {
		for _, group := range []int{1, 4, 8} {
			t.Run(fmt.Sprintf("groups of %d, %d apart", group, stride), func(t *testing.T) {
				x := newFakeRx(t, stride)
				fakeport.Group(group)
				q := x.q
				mem := make([]byte, 65*256)
				var mine []packetio.Desc
				tooLong, asked := 0, map[int]int{}
				for turn := 0; turn < 60000; turn++ {
					if len(x.wait) < 100 && x.rnd.Intn(3) > 0 {
						x.arrive(x.rnd.Intn(40))
					} else {
						x.arrive(0)
					}
					stash := len(q.stash)
					ready := stash > 0 || len(x.wait) >= group
					switch x.rnd.Intn(8) {
					case 0:
						if n, err := q.Poll(0); err != nil || n < stash || ready != (n > 0) {
							t.Fatalf("Poll: %d, %v; %d in the stash, %d wait", n, err, stash, len(x.wait))
						}
					case 1:
						if n := q.NumReceived(); n < stash || ready != (n > 0) {
							t.Fatalf("NumReceived: %d; %d in the stash, %d wait", n, stash, len(x.wait))
						}
					case 2:
						n := x.rnd.Intn(66)
						got := q.Receive(n)
						if len(got) > n || (len(got) > 0) != (ready && n > 0) {
							t.Fatalf("Receive(%d): %d; %d in the stash, %d wait", n, len(got), stash, len(x.wait))
						}
						for _, d := range got {
							x.check(q.Region().Frame(d))
						}
						mine = append(mine, got...)
					case 3:
						k := x.rnd.Intn(len(mine) + 1)
						q.Recycle(mine[:k])
						mine = slices.Delete(mine, 0, k)
					default:
						size := x.rnd.Intn(66)
						if x.rnd.Intn(2) == 0 {
							size = 1 + x.rnd.Intn(9)
						}
						asked[size]++
						into := make([]packetio.Desc, size)
						for i := range into {
							into[i] = packetio.Desc{Addr: uint64(i * 256), Len: 256}
							if x.rnd.Intn(4) == 0 {
								into[i].Len = uint32(1 + x.rnd.Intn(220))
							}
						}
						room := slices.Clone(into)
						n, long, err := q.ReceiveInto(mem, into)
						if err != nil || n+long > size || (n+long > 0) != (ready && size > 0) {
							t.Fatalf("ReceiveInto with %d entries: %d, %d, %v; %d in the stash, %d wait",
								size, n, long, err, stash, len(x.wait))
						}
						if stash > 0 && len(q.stash) != stash-min(size, stash) {
							t.Fatalf("ReceiveInto with %d entries left %d of %d in the stash", size, len(q.stash), stash)
						}
						at, dropped := 0, 0
						for range n + long {
							if x.lens[x.next] > int(room[at].Len) {
								dropped++
								x.next++
								continue
							}
							x.check(mem[into[at].Addr:][:into[at].Len])
							at++
						}
						if at != n || dropped != long {
							t.Fatalf("ReceiveInto with %d entries: %d and %d too long, want %d and %d", size, n, long, at, dropped)
						}
						tooLong += long
					}
					x.wait = x.wait[len(x.wait)-fakeport.Left():]
				}
				for n := 0; n < 66; n++ {
					if asked[n] < 100 {
						t.Errorf("only %d calls with %d entries", asked[n], n)
					}
				}
				st, err := q.Stats()
				bytes := 0
				for _, l := range x.lens[:x.next+len(q.stash)] {
					bytes += l
				}
				if err != nil || st.Packets != uint64(x.next+len(q.stash)) || st.Bytes != uint64(bytes) ||
					st.Backend["too_long"] != uint64(tooLong) || st.Errors != 0 || tooLong < 1000 {
					t.Errorf("%+v, %v; want %d packets of %d bytes and %d too long", st, err, x.next+len(q.stash), bytes, tooLong)
				}
				if n := q.NumFreeFrames() + q.NumOutstanding() + len(q.stash) + len(mine); n != fakeFrames {
					t.Errorf("%d frames of %d", n, fakeFrames)
				}
				if n := len(x.lens) - x.next - len(q.stash); n != len(x.wait) {
					t.Errorf("%d packets wait, and %d are missing", len(x.wait), n)
				}
			})
		}
	}
}

// What was received before a queue failed is handed out, and then only the error.
func TestReceiveIntoAfterAFailure(t *testing.T) {
	x := newFakeRx(t, 2048)
	q := x.q
	x.arrive(20)
	if n, err := q.Poll(0); n != 20 || err != nil {
		t.Fatal(n, err)
	}
	x.wait = nil
	x.arrive(20)
	BreakRx(q)
	mem, into := make([]byte, 12*256), make([]packetio.Desc, 12)
	for _, want := range []int{12, 8, 0, 0} {
		for i := range into {
			into[i] = packetio.Desc{Addr: uint64(i * 256), Len: 256}
		}
		n, long, err := q.ReceiveInto(mem, into)
		if n != want || long != 0 || !errors.Is(err, packetio.ErrQueueFailed) {
			t.Fatalf("%d, %d, %v; want %d and ErrQueueFailed", n, long, err, want)
		}
		for _, d := range into[:n] {
			x.check(mem[d.Addr:][:d.Len])
		}
	}
	if n, _, err := q.ReceiveInto(mem, into[:1]); n != 0 || !errors.Is(err, packetio.ErrQueueFailed) {
		t.Fatal(n, err)
	}
	// The entries are looked at before anything else, as on a queue that works.
	for _, entries := range []int{1, 12} {
		into := make([]packetio.Desc, entries)
		if n, long, err := q.ReceiveInto(mem, into); n != 0 || long != 0 || !errors.Is(err, packetio.ErrBadLength) {
			t.Errorf("%d entries without room: %d, %d, %v; want ErrBadLength", entries, n, long, err)
		}
	}
	if fakeport.Left() != 20 {
		t.Error("a failed queue asked the driver for packets")
	}
}

// The good packets before a wrong buffer are handed out with the error, by the call that asked
// the driver for them.
func TestReceiveIntoFindsAFailure(t *testing.T) {
	x := newFakeRx(t, 2048)
	x.arrive(20)
	fakeport.Give(slices.Insert(slices.Clone(x.wait), 12, x.wait[0]+8))
	mem, into := make([]byte, 24*256), make([]packetio.Desc, 24)
	for i := range into {
		into[i] = packetio.Desc{Addr: uint64(i * 256), Len: 256}
	}
	n, long, err := x.q.ReceiveInto(mem, into)
	if n != 20 || long != 0 || !errors.Is(err, packetio.ErrQueueFailed) {
		t.Fatalf("%d, %d, %v; want 20 and ErrQueueFailed", n, long, err)
	}
	for _, d := range into[:n] {
		x.check(mem[d.Addr:][:d.Len])
	}
}

// Neither with packets nor without, also when Poll found the first of them or one is too
// long.
func TestReceiveIntoDoesNotAllocate(t *testing.T) {
	for _, how := range []string{"none", "some", "after Poll", "too long"} {
		for _, n := range []int{1, 7, 32, 64} {
			t.Run(fmt.Sprintf("%s, %d entries", how, n), func(t *testing.T) {
				x := newFakeRx(t, 2048)
				mem, into := make([]byte, 64*256), make([]packetio.Desc, 64)
				x.lens = make([]int, 0, 1<<16)
				got, dropped := 0, 0
				turn := func() {
					for i := range into[:n] {
						into[i] = packetio.Desc{Addr: uint64(i * 256), Len: 256}
					}
					if how == "too long" {
						into[0].Len = 100
					}
					k, tooLong, err := x.q.ReceiveInto(mem, into[:n])
					if err != nil {
						t.Fatal(err)
					}
					got, dropped = got+k, dropped+tooLong
				}
				const runs = 50
				allocs := 0.0
				for range runs {
					if how != "none" {
						x.wait = x.wait[:0]
						x.arrive(n) // it allocates, so it is not measured
					}
					if how == "after Poll" {
						if _, err := x.q.Poll(0); err != nil {
							t.Fatal(err)
						}
					}
					allocs += allocations(turn)
				}
				if allocs != 0 {
					t.Errorf("%.0f allocations in %d calls", allocs, runs)
				}
				if want := runs * n; how != "none" && got+dropped != want || (how == "too long") != (dropped > 0) {
					t.Errorf("%d packets and %d too long, want %d", got, dropped, want)
				}
			})
		}
	}
}

// allocations is how many times f allocates.
func allocations(f func()) float64 {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return float64(after.Mallocs - before.Mallocs)
}

// Without memory every entry is a bad one, and no packet is lost for it.
func TestReceiveIntoWithoutMemory(t *testing.T) {
	x := newFakeRx(t, 2048)
	x.arrive(3)
	for _, entries := range []int{1, 32} {
		into := make([]packetio.Desc, entries)
		for i := range into {
			into[i].Len = 1
		}
		if n, tooLong, err := x.q.ReceiveInto(nil, into); n != 0 || tooLong != 0 || !errors.Is(err, packetio.ErrBadLength) {
			t.Fatalf("%d, %d, %v", n, tooLong, err)
		}
	}
	mem := make([]byte, 3*256)
	into := []packetio.Desc{{Addr: 0, Len: 256}, {Addr: 256, Len: 256}, {Addr: 512, Len: 256}}
	n, tooLong, err := x.q.ReceiveInto(mem, into)
	if n != 3 || tooLong != 0 || err != nil {
		t.Fatalf("%d, %d, %v; want the 3 that waited", n, tooLong, err)
	}
	for _, d := range into {
		x.check(mem[d.Addr:][:d.Len])
	}
}

// A driver that gives more buffers than it has gives one that is somebody else's. None of
// the batch is delivered, none goes back to the driver, and the queue stops.
func TestReceiveIntoWithMoreBuffersThanTheDriverHas(t *testing.T) {
	x := newFakeRx(t, 2048)
	x.arrive(1)
	for len(x.wait) < 64 {
		x.wait = append(x.wait, x.wait[0])
	}
	fakeport.Give(x.wait)
	mem, into := make([]byte, 256), make([]packetio.Desc, 64)
	for i := range into {
		into[i].Len = 256
	}
	_, at := x.m.Supply.Raw()
	tail := at.Tail
	n, _, err := x.q.q.ReceiveInto(mem, into)
	if n != 0 || !errors.Is(err, packetio.ErrQueueFailed) || at.Tail != tail {
		t.Fatalf("%d, %v, and %d went into the supply; want none and ErrQueueFailed", n, err, at.Tail-tail)
	}
	x.q.q.Close()
	if n, _, err := x.q.q.ReceiveInto(mem, into); n != 0 || !errors.Is(err, packetio.ErrClosed) {
		t.Fatalf("closed: %d, %v", n, err)
	}
}

// waysToReceive is every way a packet can come to the program, with what it gets.
func waysToReceive() map[string]func(q *RxQueue) ([][]byte, error) {
	take := func(q *RxQueue, entries int) ([][]byte, error) {
		mem, into := make([]byte, entries*256), make([]packetio.Desc, entries)
		for i := range into {
			into[i] = packetio.Desc{Addr: uint64(i * 256), Len: 256}
		}
		n, _, err := q.ReceiveInto(mem, into)
		var got [][]byte
		for _, d := range into[:n] {
			got = append(got, mem[d.Addr:][:d.Len])
		}
		return got, err
	}
	return map[string]func(q *RxQueue) ([][]byte, error){
		"direct":           func(q *RxQueue) ([][]byte, error) { return take(q, 16) },
		"few entries":      func(q *RxQueue) ([][]byte, error) { return take(q, 7) },
		"after Poll":       func(q *RxQueue) ([][]byte, error) { q.Poll(0); return take(q, 16) },
		"after a count":    func(q *RxQueue) ([][]byte, error) { q.NumReceived(); return take(q, 16) },
		"a few after Poll": func(q *RxQueue) ([][]byte, error) { q.Poll(0); return take(q, 5) },
		"Receive": func(q *RxQueue) ([][]byte, error) {
			var got [][]byte
			for _, d := range q.Receive(16) {
				got = append(got, q.Region().Frame(d))
			}
			return got, q.Err()
		},
	}
}

// A buffer that is anything but the mbuf of one of the queue's own frames ends the queue,
// by whatever way the packet comes. Rounding the address down to a frame would give that
// frame a second owner.
func TestOnlyTheQueuesOwnBuffersAreReceived(t *testing.T) {
	strides := []int{2048}
	if mempoolHeader == 64 {
		strides = append(strides, 2112, 4160)
	}
	ways := waysToReceive()
	for _, stride := range strides {
		mbufAt := uint64(mempoolHeader)
		own := func(frame int) uint64 { return uint64((fakeFirst+frame)*stride) + mbufAt }
		size := uint64(stride)
		bad := map[string]uint64{
			"8 behind the mbuf":             own(20) + 8,
			"the line behind the mbuf":      own(20) + 64,
			"the packet buffer":             own(20) + 128,
			"the last line of the frame":    own(20) + size - 64 - mbufAt,
			"the last line of the last one": own(fakeFrames-1) + size - 64 - mbufAt,
			"the queue before":              own(-1),
			"the queue behind":              own(fakeFrames),
			"the region's last frame":       own(fakeFrames + fakeFirst - 1),
		}
		if mbufAt != 0 {
			bad["the start of the frame"] = own(20) - mbufAt
		}
		for what, off := range bad {
			for way, receive := range ways {
				t.Run(fmt.Sprintf("%d apart, %s, %s", stride, what, way), func(t *testing.T) {
					x := newFakeRx(t, stride)
					x.arrive(4)
					region := x.q.dev.region
					// Whatever is taken for the mbuf there, it describes a good packet.
					at := int(off)
					was := slices.Clone(region.Bytes[at:][:mbuf.Size])
					t.Cleanup(func() { copy(region.Bytes[at:], was) }) // there may be a header of the mempool
					mbuf.PrepareTx(region.Bytes, at, x.m.VA, mbuf.Headroom, 100)
					wait := slices.Insert(slices.Clone(x.wait), 2, region.VA+off)
					fakeport.Give(wait)
					got, err := receive(x.q)
					if !errors.Is(err, packetio.ErrQueueFailed) {
						t.Fatalf("%d packets and %v, want ErrQueueFailed", len(got), err)
					}
					if which := fmt.Sprintf("address %#x,", region.VA+off); !strings.Contains(err.Error(), which) {
						t.Errorf("%v, and it was %s", err, which)
					}
					if len(got) != 4 {
						t.Fatalf("%d packets, want the 4 good ones", len(got))
					}
					for _, b := range got {
						x.check(b)
					}
					if n := x.q.q.Stats.Foreign.Load(); n != 1 {
						t.Errorf("%d foreign buffers counted, want 1", n)
					}
					if n := x.q.q.PoolRejected(); n != 0 {
						t.Errorf("the pool refused %d", n)
					}
				})
			}
		}
	}
}

// The buffer may be the queue's own and the packet still be elsewhere: some drivers can
// attach other memory to an mbuf. What follows the header is then not the packet, and the
// memory would never be let go of.
func TestAPacketInOtherMemoryEndsTheQueue(t *testing.T) {
	strides := []int{2048}
	if mempoolHeader == 64 {
		strides = append(strides, 2112, 4160)
	}
	for _, stride := range strides {
		for name, flag := range map[string]uint64{"external": 1 << 61, "indirect": 1 << 62} {
			for _, where := range []struct{ segs, bad int }{{1, 0}, {3, 0}, {3, 1}, {3, 2}} {
				for way, receive := range waysToReceive() {
					t.Run(fmt.Sprintf("%d apart, %s, segment %d of %d, %s", stride, name, where.bad, where.segs, way), func(t *testing.T) {
						x := newFakeRx(t, stride)
						vas, _ := x.m.Take(where.segs)
						b, base := x.q.dev.region.Bytes, x.q.dev.region.VA
						for i, va := range vas {
							at := int(va - base)
							mbuf.PrepareTx(b, at, x.m.VA, mbuf.Headroom, 100)
							flags := uint64(mbuf.RxIPChecksumGood | mbuf.RxL4ChecksumGood)
							if i == where.bad {
								flags |= flag
							}
							mbuf.SetOlFlags(b, at, flags)
							if i > 0 {
								mbuf.SetNext(b, int(vas[i-1]-base), va)
							}
						}
						mbuf.SetNbSegs(b, int(vas[0]-base), uint16(where.segs))
						x.arrive(4)
						fakeport.Give(slices.Insert(slices.Clone(x.wait), 2, vas[0]))
						frames := x.q.NumFreeFrames() + x.q.NumOutstanding()
						got, err := receive(x.q)
						if !errors.Is(err, packetio.ErrQueueFailed) || !strings.Contains(err.Error(), "other memory") {
							t.Fatalf("%d packets and %v, want ErrQueueFailed for a packet in other memory", len(got), err)
						}
						if len(got) != 4 {
							t.Fatalf("%d packets, want the 4 good ones", len(got))
						}
						for _, p := range got {
							x.check(p)
						}
						// Not one of its buffers goes back: whoever got it would write
						// to that memory.
						for x.m.Supply.Len() > 0 {
							for _, va := range x.m.Supply.Pop(64, nil) {
								if slices.Contains(vas, va) {
									t.Error("the driver was given the buffer back")
								}
							}
						}
						st, _ := x.q.Stats()
						if n := x.q.NumFreeFrames() + x.q.NumOutstanding(); st.Backend["foreign"] != 1 || way != "Receive" && !strings.Contains(way, "after") && n != frames {
							t.Errorf("%d foreign, %d frames of %d", st.Backend["foreign"], n, frames)
						}
					})
				}
			}
		}
	}
}

// Each packet says that it is one buffer and has another one behind it. The checked build ends
// the queue for the first. Otherwise the second buffer is lost each time, and the statistics
// show it in the end: the driver finds no more, and the queue still counts them as out.
func TestABufferBehindAWholePacket(t *testing.T) {
	mem := make([]byte, 8*64)
	for way, receive := range map[string]func(q *RxQueue) int{
		"Receive": func(q *RxQueue) int {
			got := q.Receive(4)
			q.Recycle(got)
			q.Fill(q.NumFreeFillSlots())
			return len(got)
		},
		"ReceiveInto": func(q *RxQueue) int {
			into := make([]packetio.Desc, 8) // as many as one call into C is for
			for i := range into {
				into[i] = packetio.Desc{Addr: uint64(i * 64), Len: 64}
			}
			n, _, _ := q.ReceiveInto(mem, into)
			return n
		},
	} {
		t.Run(way, func(t *testing.T) { aBufferBehindAWholePacket(t, receive) })
	}
}

func aBufferBehindAWholePacket(t *testing.T, receive func(q *RxQueue) int) {
	x := newFakeRx(t, 2048)
	b, base := x.q.dev.region.Bytes, x.q.dev.region.VA
	seen := 0
	for range 2 * fakeFrames {
		vas, ok := x.m.Take(2)
		if !ok {
			break
		}
		for _, va := range vas {
			mbuf.PrepareTx(b, int(va-base), x.m.VA, mbuf.Headroom, 60)
		}
		mbuf.SetNext(b, int(vas[0]-base), vas[1])
		fakeport.Give(vas[:1])
		seen += receive(x.q)
		if x.q.Err() != nil {
			break
		}
	}
	if pool.Checked() {
		if err := x.q.Err(); seen != 0 || !errors.Is(err, packetio.ErrQueueFailed) {
			t.Errorf("%d packets, and the queue says %v", seen, err)
		}
		return
	}
	st, _ := x.q.Stats()
	if x.q.Err() != nil || seen < fakeFrames/2 || st.Backend["supply_empty"] == 0 ||
		st.Backend["outstanding"] < fakeFrames-1 || x.q.NumFreeFrames() > 1 {
		t.Errorf("%d packets, %v, and the statistics are %v", seen, x.q.Err(), st.Backend)
	}
}

// The same for what the driver gives back unused, as when a port stops.
func TestOnlyTheQueuesOwnBuffersComeBack(t *testing.T) {
	for _, off := range []uint64{8, 64, fakeFrames * 2048} {
		t.Run(fmt.Sprintf("%d behind a buffer", off), func(t *testing.T) {
			x := newFakeRx(t, 2048)
			frames := x.q.NumFreeFrames() + x.q.NumOutstanding()
			x.arrive(1)
			x.m.Returned.PushOne(x.wait[0] + off)
			fakeport.Give(nil)
			x.q.Fill(1)
			which := fmt.Sprintf("address %#x,", x.wait[0]+off)
			if err := x.q.Err(); !errors.Is(err, packetio.ErrQueueFailed) || !strings.Contains(err.Error(), which) {
				t.Errorf("%v, want ErrQueueFailed for %s", err, which)
			}
			if n := x.q.NumFreeFrames() + x.q.NumOutstanding(); n != frames {
				t.Errorf("%d frames, want %d", n, frames)
			}
		})
	}
}

// A driver is asked for a group of packets also when the caller wants fewer. The others are
// kept for later, and the damaged ones among them are gone at once.
func TestASmallReceiveIntoTakesAGroup(t *testing.T) {
	x := newFakeRx(t, 2048)
	x.arrive(20)
	for _, va := range x.wait[1:4] { // without a byte in them
		mbuf.PrepareTx(x.q.dev.region.Bytes, int(va-x.q.dev.region.VA), x.m.VA, mbuf.Headroom, 0)
	}
	mem, into := make([]byte, 256), []packetio.Desc{{Len: 256}}
	n, long, err := x.q.ReceiveInto(mem, into)
	if n != 1 || long != 0 || err != nil {
		t.Fatal(n, long, err)
	}
	x.check(mem[:into[0].Len])
	if fakeport.Left() != 12 || len(x.q.stash) != 4 || x.q.q.Stats.BadLen.Load() != 3 {
		t.Errorf("the driver has %d of 20 left, %d are kept and %d were damaged", fakeport.Left(), len(x.q.stash), x.q.q.Stats.BadLen.Load())
	}
}

// Packets counts what came from the driver, also when it was too long for its entry.
func TestPacketsThatAreTooLongAreCounted(t *testing.T) {
	x := newFakeRx(t, 2048)
	x.arrive(32)
	mem, into := make([]byte, 32), make([]packetio.Desc, 32)
	for i := range into {
		into[i] = packetio.Desc{Addr: uint64(i), Len: 1}
	}
	n, long, err := x.q.ReceiveInto(mem, into)
	st, _ := x.q.Stats()
	if n != 0 || long != 32 || err != nil || st.Packets != 32 || st.Backend["too_long"] != 32 || st.Errors != 0 {
		t.Errorf("%d, %d, %v, %+v", n, long, err, st)
	}
}

// Frees that do not fit the returned ring are found by a monitoring goroutine that asks only
// Err or Stats, too. The queue itself has failed then, and it is counted.
func TestErrAndStatsSeeAnOverflow(t *testing.T) {
	type pub interface{ Err() error }
	for _, tx := range []bool{false, true} {
		for _, first := range []string{"Err", "Stats"} {
			t.Run(fmt.Sprintf("tx %v, %s", tx, first), func(t *testing.T) {
				x := newFakeRx(t, 2048)
				dead := x.q.q.Dead
				var q pub = x.q
				stats := func() (errs, drops uint64) {
					s, _ := x.q.Stats()
					return s.Errors, s.Backend["mempool_drops"]
				}
				if tx { // two rings, and it is the second
					var qs []*queue.Tx
					for range 2 {
						ring, _ := queue.NewRing(256)
						one, err := queue.NewTx(queue.Config{Region: x.q.dev.region.Bytes, RegionVA: x.q.dev.region.VA, Layout: x.q.dev.layout,
							PoolVA: x.m.VA, Frames: fakeFrames, Depth: fakeDepth, Returned: ring, PMD: &shortDriver{}})
						if err != nil {
							t.Fatal(err)
						}
						qs = append(qs, one)
					}
					sound, err := eal.NewMempool("piosound", x.q.dev.region, x.q.dev.layout, 0, fakeFirst, 256, -1)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { sound.Free() })
					out := &TxQueue{dev: x.q.dev, qs: qs, pools: []*eal.Mempool{sound, x.m}}
					q, dead = out, qs[1].Dead
					stats = func() (errs, drops uint64) {
						if qs[0].Dead() != nil {
							t.Error("the other ring has failed")
						}
						s, _ := out.Stats()
						return s.Errors, s.Backend["mempool_drops"]
					}
				}
				if errs, drops := stats(); q.Err() != nil || errs != 0 || drops != 0 {
					t.Fatalf("a good queue: %v, %d, %d", q.Err(), errs, drops)
				}
				vas, _ := x.m.Take(100)
				for range x.m.Returned.Cap() {
					x.m.Give(vas[:1])
				}
				x.m.Give(vas[:3])
				if first == "Err" {
					q.Err()
				} else {
					stats()
				}
				if err := dead(); !errors.Is(err, packetio.ErrQueueFailed) || q.Err() != err {
					t.Errorf("after %s the ring says %v, and the queue %v", first, err, q.Err())
				}
				if errs, drops := stats(); errs != 1 || drops != 3 {
					t.Errorf("%d errors and %d drops, want 1 and 3", errs, drops)
				}
			})
		}
	}
}

// bulk has the driver take 64 buffers, or none if there are fewer. That is stricter than
// net_memif and net_vhost, which take at most 32 at a time. The first of them is a packet if
// one waits, and then the next two are one if there is to be a chain. The driver frees the
// others. It is called before the queue asks for packets.
func (x *fakeRx) bulk(packet *bool, chain bool) {
	vas, ok := x.m.Take(64)
	if !ok {
		fakeport.Give(nil)
		return
	}
	b, base := x.q.dev.region.Bytes, x.q.dev.region.VA
	var got []uint64
	if *packet {
		mbuf.PrepareTx(b, int(vas[0]-base), x.m.VA, mbuf.Headroom, 60)
		got, vas, *packet = vas[:1:1], vas[1:], false
	}
	if chain {
		for _, va := range vas[:2] {
			mbuf.PrepareTx(b, int(va-base), x.m.VA, mbuf.Headroom, 60)
		}
		mbuf.SetNbSegs(b, int(vas[0]-base), 2)
		mbuf.SetNext(b, int(vas[0]-base), vas[1])
		got, vas = append(got, vas[0]), vas[2:]
	}
	fakeport.Give(got)
	x.m.Give(vas)
}

// A program that has just called Fill finds the next packet with Poll, whatever the driver
// did not use and the queue dropped before, and whether it calls Fill after each Receive.
func TestPollFindsTheNextPacketAfterAnyFill(t *testing.T) {
	for name, c := range map[string]struct {
		receives int
		chain    bool
		fill     func(q *RxQueue, recycled int)
	}{
		"all that is free, 3 receives":  {3, false, func(q *RxQueue, _ int) { q.Fill(q.NumFreeFillSlots()) }},
		"what it recycled, 3 receives":  {3, false, func(q *RxQueue, recycled int) { q.Fill(recycled) }},
		"what it recycled, with chains": {1, true, func(q *RxQueue, recycled int) { q.Fill(recycled) }},
	} {
		t.Run(name, func(t *testing.T) {
			x := newFakeRx(t, 2048)
			for round := range 100 {
				recycled := 0
				for range c.receives {
					waiting := true
					x.bulk(&waiting, c.chain)
					got := x.q.Receive(64)
					recycled += len(got)
					x.q.Recycle(got)
				}
				c.fill(x.q, recycled)
				waiting, found := true, 0
				for try := 0; try < 3 && found == 0; try++ {
					x.bulk(&waiting, false)
					n, err := x.q.Poll(0)
					if err != nil {
						t.Fatal(err)
					}
					found = n
				}
				if found != 1 {
					t.Fatalf("round %d: Poll found %d packets, the driver can have %d of %d buffers, and %d are free",
						round, found, x.m.Supply.Len(), fakeFrames, x.q.NumFreeFrames())
				}
				x.q.Recycle(x.q.Receive(1))
				x.q.Fill(1)
			}
		})
	}
}
