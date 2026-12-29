//go:build linux && cgo && dpdk && (amd64 || arm64)

package dpdk

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk/internal/eal"
	"github.com/atoonk/packetio/dpdk/internal/mbuf"
	"github.com/atoonk/packetio/dpdk/internal/queue"
	"github.com/atoonk/packetio/internal/pool"
)

// shortDriver frees sent buffers only in a burst with a packet, and only as many
// as that burst has no room for. Everything it has is finished at once.
type shortDriver struct {
	size    int
	back    *queue.Ring
	holding []uint64
	twice   bool // it takes all, and frees the first two times
}

func (d *shortDriver) TxBurst(mbufs []uint64) int {
	if d.twice {
		d.back.PushOne(mbufs[0])
		d.back.PushOne(mbufs[0])
		return len(mbufs)
	}
	d.free(len(mbufs) - (d.size - len(d.holding)))
	n := min(len(mbufs), d.size-len(d.holding))
	d.holding = append(d.holding, mbufs[:n]...)
	return n
}

func (d *shortDriver) free(n int) {
	for ; n > 0 && len(d.holding) > 0; n-- {
		if !d.back.PushOne(d.holding[0]) {
			panic("the returned ring is full")
		}
		d.holding = d.holding[1:]
	}
}

func (d *shortDriver) Poke(int) bool        { return true }
func (d *shortDriver) RxBurst([]uint64) int { return 0 }

// testQueue is a TxQueue of several rings over such drivers. The last frames of
// the region belong to nobody: they stand for a receive queue's.
func testQueue(t *testing.T, rings, frames, depth, others int) (*TxQueue, []*shortDriver, []packetio.Desc) {
	t.Helper()
	l := mbuf.Layout{FrameSize: 2048, Stride: 2112, ObjHeader: 64, MbufSize: mbuf.Size, Headroom: 128}
	const va = 0x7f0000000000
	total := rings*frames + others
	d := &Device{layout: l, region: &eal.Region{Bytes: make([]byte, total*l.Stride), VA: va}}
	d.view = region{d.region.Bytes, pool.NewSpacing(l.Stride), uint64(l.FrameSize), total}
	d.cfg.frames = total
	for i := 0; i < total; i++ {
		f := i * l.Stride
		buf := va + uint64(l.BufferOffset(f))
		mbuf.SetBuffer(d.region.Bytes, l.MbufOffset(f), buf, buf, uint16(l.BufferLen()))
	}
	q := &TxQueue{dev: d}
	q.pinOnce.Do(func() {})
	var drivers []*shortDriver
	for i := 0; i < rings; i++ {
		back, err := queue.NewRing(1024)
		if err != nil {
			t.Fatal(err)
		}
		drv := &shortDriver{size: depth, back: back}
		tx, err := queue.NewTx(queue.Config{Region: d.region.Bytes, RegionVA: va, Layout: l, PoolVA: uint64(i+1) << 20,
			FirstFrame: i * frames, Frames: frames, Depth: depth, Returned: back, PMD: drv})
		if err != nil {
			t.Fatal(err)
		}
		drivers, q.qs = append(drivers, drv), append(q.qs, tx)
	}
	queue.Join(q.qs)
	var strangers []packetio.Desc
	for i := rings * frames; i < total; i++ {
		strangers = append(strangers, packetio.Desc{Addr: uint64(i*l.Stride + l.BufferOffset(0) + l.Headroom), Len: 60})
	}
	return q, drivers, strangers
}

func filled(descs []packetio.Desc) []packetio.Desc {
	out := append([]packetio.Desc(nil), descs...)
	for i := range out {
		out[i].Len = 60
	}
	return out
}

// A program allocates two batches before it sends either, or sends one in two
// parts, so what it takes from one ring goes out by several. A ring can run out of
// frames that way while the next has plenty. The program calls Transmit only when
// it has a packet, as programs do.
func TestADryRingDoesNotStopTheOthers(t *testing.T) {
	for _, rings := range []int{2, 4} {
		q, _, _ := testQueue(t, rings, 16, 8, 0)
		sent, idle := 0, 0
		for turn := 0; sent < 2000; turn++ {
			a := filled(q.Alloc(8))
			b := filled(q.Alloc(8))
			for _, part := range [][]packetio.Desc{a[:len(a)/2], a[len(a)/2:], b} {
				if len(part) == 0 {
					continue
				}
				n := q.Transmit(part)
				q.Free(part[n:])
				sent += n
				if n > 0 {
					idle = 0
				}
			}
			if turn%3 == 0 { // completions are looked at late
				q.Complete(1 << 20)
			}
			if idle++; idle > 100 {
				t.Fatalf("%d rings: stopped after %d packets, with %d free frames and %d in flight",
					rings, sent, q.NumFreeFrames(), q.NumInFlight())
			}
		}
		if err := q.qs[0].Dead(); err != nil {
			t.Error(err)
		}
	}
}

// Alloc looks further when the next ring has no frames, and says that there are
// none only when no ring has any.
func TestAllocSkipsADryRing(t *testing.T) {
	q, _, _ := testQueue(t, 3, 8, 8, 0)
	all := filled(q.Alloc(8)) // ring 0 is dry now
	more := filled(q.Alloc(4))
	if len(more) != 4 || !q.qs[1].Owns(more[0].Addr) {
		t.Fatalf("got %+v with 16 frames free", more)
	}
	rest := append(filled(q.Alloc(8)), filled(q.Alloc(8))...)
	if len(rest) != 12 || q.NumFreeFrames() != 0 {
		t.Fatalf("got %d frames, and %d are free", len(rest), q.NumFreeFrames())
	}
	if ds := q.Alloc(1); len(ds) != 0 {
		t.Fatalf("got %+v from nowhere", ds)
	}
	st, err := q.Stats()
	if err != nil || st.PoolEmpty != 1 {
		t.Errorf("counted %d times that there were no frames, %v", st.PoolEmpty, err)
	}
	for _, ds := range [][]packetio.Desc{all, more, rest} {
		q.Free(ds)
	}
	if q.NumFreeFrames() != 24 {
		t.Errorf("%d frames free", q.NumFreeFrames())
	}
}

// Closed with one frame more than its depth on the way, all of them received ones:
// the port stops, which frees them all, and the caller gets every one.
func TestCloseWithAFrameTooMany(t *testing.T) {
	q, drivers, strangers := testQueue(t, 1, 8, 8, 9)
	if n := q.Transmit(strangers[:8]); n != 8 {
		t.Fatal(n)
	}
	if n := q.Transmit(strangers[8:]); n != 1 || q.NumInFlight() != 9 {
		t.Fatalf("sent %d, %d in flight", n, q.NumInFlight())
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	drivers[0].free(8)
	if n := q.Complete(1 << 20); n != 9 {
		t.Errorf("completed %d", n)
	}
	seen := map[uint64]bool{}
	for _, d := range q.Reclaim(1<<20, nil) {
		seen[d.Addr] = true
	}
	for _, d := range strangers {
		if !seen[d.Addr] {
			t.Errorf("frame %#x did not come back", d.Addr)
		}
	}
	if q.NumInFlight() != 0 || q.qs[0].Dead() != nil {
		t.Errorf("%d in flight, %v", q.NumInFlight(), q.qs[0].Dead())
	}
}

// groupDriver receives in groups of eight, and gives nothing to whoever asks for a number
// that is not a multiple of that. rte_ethdev.h allows it.
type groupDriver struct {
	shortDriver
	supply  *queue.Ring
	waiting int
	seq     byte
	d       *Device
}

func (g *groupDriver) RxBurst(out []uint64) int {
	n := min(len(out), g.waiting)
	if len(out)%8 != 0 || n == 0 || !g.supply.PopBulk(out, n) {
		return 0
	}
	g.waiting -= n
	l := g.d.layout
	for _, va := range out[:n] {
		m := int(va - g.d.region.VA)
		mbuf.PrepareTx(g.d.region.Bytes, m, 1, uint16(l.Headroom), 60)
		g.seq++
		g.d.region.Bytes[m-l.ObjHeader+l.BufferOffset(0)+l.Headroom] = g.seq
	}
	return n
}

// A program that has room for one packet, or for three, gets that many, each of
// them once and in order, whatever the driver wants to be asked for.
func TestReceiveAFew(t *testing.T) {
	for _, depth := range []int{4, 32} { // 4 is less than a driver is asked for
		t.Run(fmt.Sprintf("depth %d", depth), func(t *testing.T) { receiveAFew(t, depth) })
	}
}

func receiveAFew(t *testing.T, depth int) {
	tq, _, _ := testQueue(t, 1, 64, 8, 0)
	d := tq.dev
	supply, err := queue.NewRing(64)
	if err != nil {
		t.Fatal(err)
	}
	back, err := queue.NewRing(64)
	if err != nil {
		t.Fatal(err)
	}
	drv := &groupDriver{d: d, supply: supply}
	rx, err := queue.NewRx(queue.Config{Region: d.region.Bytes, RegionVA: d.region.VA, Layout: d.layout, PoolVA: 1,
		Frames: 64, Depth: depth, Supply: supply, Returned: back, PMD: drv})
	if err != nil {
		t.Fatal(err)
	}
	q := &RxQueue{q: rx, dev: d}
	q.pinOnce.Do(func() {})
	want := byte(0)
	for turn := 0; turn < 3000; turn++ {
		q.Fill(q.NumFreeFillSlots())
		if drv.waiting < 8 {
			drv.waiting += 13
		}
		max := 1 + turn%11
		got := q.Receive(max)
		if len(got) == 0 || len(got) > max {
			t.Fatalf("turn %d: %d packets of %d, and %d wait", turn, len(got), max, drv.waiting)
		}
		for _, p := range got {
			if want++; q.Region().Frame(p)[0] != want {
				t.Fatalf("turn %d: packet %d, want %d", turn, q.Region().Frame(p)[0], want)
			}
		}
		q.Recycle(got)
	}
	if n := rx.NumFreeFrames() + rx.NumOutstanding() + len(q.stash); n != 64 {
		t.Errorf("%d frames of 64", n)
	}
}

// A driver that frees only when it is short of room has room for a whole batch of
// SendFunc or TransmitFrom on every call, and the rings take turns.
func TestWholeBatchesOnEveryRing(t *testing.T) {
	const rings, depth = 3, 16
	for name, send := range ownSenders(depth) {
		q, drivers, _ := testQueue(t, rings, 2*depth, depth, 1)
		for call := range 100 {
			ring := call % rings
			before := q.qs[ring].Stats.Packets.Load()
			if n, err := send(q); n != depth || err != nil {
				t.Fatalf("%s: call %d sent %d, %v", name, call, n, err)
			}
			if got := q.qs[ring].Stats.Packets.Load() - before; got != depth || len(drivers[ring].holding) != depth {
				t.Fatalf("%s: call %d: ring %d sent %d and has %d", name, call, ring, got, len(drivers[ring].holding))
			}
		}
		if err := q.Err(); err != nil || q.NumFreeFrames()+q.NumInFlight() != rings*2*depth {
			t.Errorf("%s: %v, %d in flight, %d free", name, err, q.NumInFlight(), q.NumFreeFrames())
		}
	}
}

func ownSenders(n int) map[string]func(*TxQueue) (int, error) {
	from := make([]packetio.Desc, n)
	for i := range from {
		from[i].Len = 60
	}
	return map[string]func(*TxQueue) (int, error){
		"SendFunc":     func(q *TxQueue) (int, error) { return q.SendFunc(n, func(int, []byte) int { return 60 }) },
		"TransmitFrom": func(q *TxQueue) (int, error) { return q.TransmitFrom(make([]byte, 60), from) },
	}
}

// A failure is one ring's. The queue reports it from then on, and the other ring still
// sends, which is why a caller has to stop.
func TestAFailedRingBesideAnother(t *testing.T) {
	const depth = 16
	for name, send := range ownSenders(depth) {
		q, drivers, _ := testQueue(t, 2, 2*depth, depth, 0)
		drivers[0].back.PushOne(1) // not a frame of anybody's
		// Ring 0 meets the address in this call or in its next.
		for range 4 {
			send(q)
		}
		failed := q.Err()
		if !errors.Is(failed, packetio.ErrQueueFailed) || q.next != 0 {
			t.Fatalf("%s: Err is %v, and ring %d is next", name, failed, q.next)
		}
		for range 3 {
			before := q.qs[0].Stats.Packets.Load()
			if n, err := send(q); n != 0 || name == "TransmitFrom" && err != failed || q.qs[0].Stats.Packets.Load() != before {
				t.Errorf("%s: the failed ring sent %d, %v; want %v", name, n, err, failed)
			}
			if n, err := send(q); n != depth || err != nil {
				t.Errorf("%s: the other ring sent %d, %v", name, n, err)
			}
			if err := q.Err(); err != failed {
				t.Errorf("%s: Err is now %v, and was %v", name, err, failed)
			}
			if st, _ := q.Stats(); st.Errors != 1 {
				t.Errorf("%s: %d errors counted, want 1", name, st.Errors)
			}
		}
	}
}

// Close marks the queue before it takes the rings away.
func TestAClosedQueueDoesNotAskItsRings(t *testing.T) {
	q, drivers, _ := testQueue(t, 2, 16, 16, 0)
	q.closed.Store(true)
	from := []packetio.Desc{{Len: 60}}
	if n, err := q.TransmitFrom(make([]byte, 60), from); n != 0 || err != packetio.ErrClosed {
		t.Errorf("%d, %v; want ErrClosed", n, err)
	}
	if n := len(drivers[0].holding) + len(drivers[1].holding); n != 0 || q.next != 0 {
		t.Errorf("a ring sent %d packets", n)
	}
}

// A ring whose frames the program has all taken sends nothing, and the others go on.
func TestADryRingBesideOthers(t *testing.T) {
	const rings, depth = 3, 16
	for name, send := range ownSenders(depth) {
		q, _, _ := testQueue(t, rings, depth, depth, 1)
		mine := q.Alloc(depth)
		sent := 0
		for range 10 * rings {
			n, err := send(q)
			if err != nil || n != 0 && n != depth {
				t.Fatalf("%s: %d, %v", name, n, err)
			}
			sent += n
		}
		if sent == 0 || q.qs[0].Stats.Packets.Load() != 0 || q.qs[0].Stats.PoolEmpty.Load() == 0 {
			t.Errorf("%s: sent %d, and ring 0 %d", name, sent, q.qs[0].Stats.Packets.Load())
		}
		q.Free(mine)
		if q.next != 0 {
			t.Fatal(q.next)
		}
		if n, err := send(q); n != depth || err != nil {
			t.Errorf("%s: with its frames back the ring sent %d, %v", name, n, err)
		}
	}
}

// What a transmit ring's driver had, freed and took may all come back at once: twice the
// depth, however few frames the ring has of its own.
func TestTheReturnedRingHoldsTwiceTheDepth(t *testing.T) {
	for _, depth := range []int{1, 60, 64, 512, 900, 1000, 1025, 4096} {
		for _, frames := range []int{depth, depth + min(depth, 64), 5 * depth} {
			s := divide(0, []int{frames, frames}, 1, 1, depth)
			if s[0].ring < max(2*depth, frames) || s[1].ring < frames {
				t.Errorf("depth %d, %d frames: rings of %d and %d", depth, frames, s[0].ring, s[1].ring)
			}
		}
	}
	// And in a device.
	if os.Geteuid() != 0 || os.Getenv("PACKETIO_DPDK_DEV") != "" || os.Getenv("PACKETIO_IFACE") != "" {
		t.Skip("needs root, and an environment without hugepages")
	}
	for i, depth := range []int{64, 512, 1024} {
		for j, frames := range []int{depth + 64, 5 * depth} {
			d, err := Open(fmt.Sprintf("net_null%d", 60+4*i+j), WithoutHugePages(256),
				WithTxQueues(1), WithRxQueues(1), WithTxDepth(depth), WithRxDepth(64), WithFrames(2*frames))
			if err != nil {
				t.Fatal(err)
			}
			for _, s := range d.shares {
				want := s.frames
				if strings.HasPrefix(s.name, "piotx") {
					want = max(want, 2*depth)
				}
				if n := s.pool.Returned.Push(make([]uint64, want)); n != want {
					t.Errorf("depth %d, %s with %d frames: %d of %d buffers can come back", depth, s.name, s.frames, n, want)
				}
				s.pool.Returned.Pop(want, nil)
			}
			d.Close()
		}
	}
}

// The callback of SendFunc may send by any ring of the queue, and the queue then looks at what
// has come back on each, whatever the callback returns.
func TestWhatTheCallbackSendsOnAnotherRing(t *testing.T) {
	for _, length := range []int{0, -1, 60} {
		for _, ring := range []int{0, 1, 2} {
			q, drivers, _ := testQueue(t, 3, 16, 8, 0)
			drivers[ring].twice = true
			q.SendFunc(1, func(int, []byte) int {
				for range 3 { // each goes to the next ring
					q.TransmitFrom(make([]byte, 60), []packetio.Desc{{Len: 60}})
				}
				return length
			})
			if err := q.Err(); !errors.Is(err, packetio.ErrQueueFailed) {
				t.Errorf("ring %d, the callback returns %d: %v", ring, length, err)
			}
		}
	}
}
