//go:build linux && cgo && dpdk && (amd64 || arm64)

package eal

import (
	"encoding/binary"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk/internal/burst"
	"github.com/atoonk/packetio/dpdk/internal/burst/fakeport"
	"github.com/atoonk/packetio/dpdk/internal/count"
	"github.com/atoonk/packetio/dpdk/internal/queue"
)

// idleDriver is the pretend port as a transmit queue's Go half sees it.
type idleDriver struct{ fakeDriver }

func (idleDriver) Poke(int) bool { return true }

// reusing counts the frames that C took out of the returned ring itself.
type reusing struct {
	*burst.Tx
	n int
}

func (c *reusing) CopyFrames(mem []byte, from []packetio.Desc, reuse int, frames, scratch []uint64, n *count.Tx) (valid, sent int, fault count.Fault, ok bool) {
	c.n += reuse
	return c.Tx.CopyFrames(mem, from, reuse, frames, scratch, n)
}

// A driver may free what it was given from another thread while the queue takes frames
// out of the same ring: virtio-user does when it reconnects. The mempool, its rings and
// the C loop are the real ones. Every packet has a number, and when a frame is freed it
// must still hold the packet it was sent with: a frame taken before its address was
// there, or taken twice, would hold another.
//
// C takes the frames for the next batch out of the ring, Go those that are more than it
// needs, and on a queue that Transmit was used on Go takes them all.
func TestFramesComeBackFromAnotherThread(t *testing.T) {
	start(t)
	fakeport.Install()
	t.Cleanup(func() { fakeport.Accept(1 << 15) })
	for _, gap := range gaps() {
		for _, shared := range []bool{false, true} {
			t.Run(fmt.Sprintf("gap %d, shared %v", gap, shared), func(t *testing.T) { comeBack(t, gap, shared) })
		}
	}
}

func comeBack(t *testing.T, gap int, shared bool) {
	const frames, depth, batch = 512, 128, 32
	l := layoutOf(2048, gap)
	r, err := ReserveRegion("pio_reuse_region", 2*frames*l.Stride, l.FrameSize, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Free()
	m, err := NewMempool("pioreuse", r, l, frames, frames, 1024, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Free()
	returned, at := m.Returned.Raw()
	at.Head, at.Tail = 1<<32-5000, 1<<32-5000
	tx := burst.NewTx(fakeport.Port(), 0, r.VA, len(r.Bytes), l, m.VA)
	tx.Reuse(returned, at, r.VA+uint64(l.MbufOffset(frames*l.Stride)), frames*l.Stride)
	c := &reusing{Tx: tx}
	q, err := queue.NewTx(queue.Config{Region: r.Bytes, RegionVA: r.VA, Layout: l, PoolVA: m.VA,
		FirstFrame: frames, Frames: frames, Depth: depth, Returned: m.Returned, PMD: idleDriver{},
		Sender: tx, Framer: tx, Copier: c})
	if err != nil {
		t.Fatal(err)
	}

	type freed struct {
		vas  []uint64
		from uint64
	}
	out, wrong := make(chan freed, 4), make(chan uint64, 1)
	go func() { // the other thread
		defer close(wrong)
		runtime.LockOSThread()
		for f := range out {
			for i, va := range f.vas {
				at := int(va-r.VA) + l.MbufSize + l.Headroom
				if got := binary.LittleEndian.Uint64(r.Bytes[at:]); got != f.from+uint64(i) {
					wrong <- got
					for range out {
					}
					return
				}
			}
			for len(f.vas) > 0 { // a few at a time, so that the two meet often
				k := min(3, len(f.vas))
				m.Give(f.vas[:k])
				f.vas = f.vas[k:]
			}
		}
	}()
	// The other thread is done before the memory goes, however this test ends.
	finish := sync.OnceValues(func() (got uint64, bad bool) {
		close(out)
		for got = range wrong {
			bad = true
		}
		return got, bad
	})
	defer finish()
	mem := make([]byte, batch*64)
	from := make([]packetio.Desc, batch)
	for i := range from {
		from[i] = packetio.Desc{Addr: uint64(i * 64), Len: 60}
	}
	sent, calls, surplus, stop := uint64(0), 0, 0, time.Now().Add(2*time.Second)
	for time.Now().Before(stop) && len(wrong) == 0 {
		for i := range from {
			binary.LittleEndian.PutUint64(mem[i*64:], sent+uint64(i))
		}
		fakeport.Accept(batch - calls%3)
		fakeport.Took()
		n := 0
		if shared && calls == 0 {
			ds := slices.Clone(q.Alloc(1))
			ds[0].Len = uint32(copy(r.Bytes[ds[0].Addr:][:60], mem))
			n = q.Transmit(ds)
		} else {
			size := 1 + calls%batch
			if calls%4 == 0 {
				size = 1
			}
			if m.Returned.Len() > size {
				surplus++
			}
			if n, err = q.TransmitFrom(mem, from[:size]); err != nil {
				t.Fatal(err)
			}
		}
		if vas, taken := fakeport.Took(); n > 0 {
			if taken != n {
				t.Fatalf("the driver took %d and the queue says %d", taken, n)
			}
			out <- freed{slices.Clone(vas[:n]), sent}
		}
		sent += uint64(n)
		calls++
	}
	if got, bad := finish(); bad {
		t.Errorf("a frame was freed with packet %d in it, which is not the one it was sent with", got)
	}
	q.Complete(1 << 20)
	if q.NumInFlight() != 0 || q.NumFreeFrames() != frames || q.Dead() != nil || q.PoolRejected() != 0 || m.Drops() != 0 {
		t.Errorf("%d in flight, %d free, %d lost, %v", q.NumInFlight(), q.NumFreeFrames(), m.Drops(), q.Dead())
	}
	if sent < 50000 || surplus < 100 || shared != (c.n < 1000) {
		t.Errorf("only %d packets, %d calls with a surplus, and C took %d", sent, surplus, c.n)
	}
	t.Logf("%d packets in %d calls, %d with a surplus; C took %d", sent, calls, surplus, c.n)
}

// NumCompleted never counts what came with an overflow, however the two meet.
func TestAnOverflowWhileItIsCounted(t *testing.T) {
	start(t)
	fakeport.Install()
	const frames = 64
	l := layoutOf(2048, 0)
	r, err := ReserveRegion("pio_meet_region", frames*l.Stride, l.FrameSize, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Free()
	m, err := NewMempool("piomeet", r, l, 0, frames, frames, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Free()
	_, at := m.Returned.Raw()
	tx := burst.NewTx(fakeport.Port(), 0, r.VA, len(r.Bytes), l, m.VA)
	fakeport.Accept(frames)
	for round := range 20000 {
		at.Head, at.Tail, at.Lost = 0, 0, 0
		q, err := queue.NewTx(queue.Config{Region: r.Bytes, RegionVA: r.VA, Layout: l, PoolVA: m.VA,
			Frames: frames, Depth: frames, Returned: m.Returned, PMD: idleDriver{}, Sender: tx, Framer: tx})
		if err != nil {
			t.Fatal(err)
		}
		fakeport.Took()
		q.SendFunc(frames, func(int, []byte) int { return 60 })
		vas, _ := fakeport.Took()
		m.Give(vas[:32]) // the rest and one more follow, and 32 of those 33 fit
		more, over := append(vas[32:], vas[0]), make(chan bool)
		go func() { m.Give(more); close(over) }()
		for done := false; !done; {
			select {
			case <-over:
				done = true
			default:
			}
			if n := q.NumCompleted(); n != 0 && n != 32 {
				t.Fatalf("round %d: %d are said to be finished", round, n)
			}
		}
		if q.NumCompleted() != 0 || q.Failures() != 1 {
			t.Fatalf("round %d: %v", round, q.Dead())
		}
	}
}

// A driver frees everything it has and one more, into a returned ring that has a place for
// each frame of the queue. As many wait in the ring as are out, so only the mark that the
// mempool leaves says that something is wrong.
func TestAFullReturnedRingRunsOver(t *testing.T) {
	start(t)
	fakeport.Install()
	const frames = 64
	l := layoutOf(2048, 0)
	r, err := ReserveRegion("pio_over_region", frames*l.Stride, l.FrameSize, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Free()
	for name, call := range map[string]func(q *queue.Tx) int{
		"NumCompleted": (*queue.Tx).NumCompleted,
		"NumFreeSlots": (*queue.Tx).NumFreeSlots,
		"Complete":     func(q *queue.Tx) int { return q.Complete(frames) },
		"SendFunc":     func(q *queue.Tx) int { n, _ := q.SendFunc(1, func(int, []byte) int { return 60 }); return n },
		"TransmitFrom": func(q *queue.Tx) int {
			n, _ := q.TransmitFrom(make([]byte, 60), []packetio.Desc{{Len: 60}})
			return n
		},
	} {
		m, err := NewMempool("pioover", r, l, 0, frames, frames, -1)
		if err != nil {
			t.Fatal(err)
		}
		returned, at := m.Returned.Raw()
		tx := burst.NewTx(fakeport.Port(), 0, r.VA, len(r.Bytes), l, m.VA)
		tx.Reuse(returned, at, r.VA+uint64(l.MbufOffset(0)), frames*l.Stride)
		q, err := queue.NewTx(queue.Config{Region: r.Bytes, RegionVA: r.VA, Layout: l, PoolVA: m.VA,
			Frames: frames, Depth: frames, Returned: m.Returned, PMD: idleDriver{}, Sender: tx, Framer: tx, Copier: tx})
		if err != nil {
			t.Fatal(err)
		}
		fakeport.Accept(frames)
		fakeport.Took()
		n, err := q.SendFunc(frames, func(int, []byte) int { return 60 })
		vas, _ := fakeport.Took()
		if n != frames || err != nil || len(vas) != frames || len(returned) != frames {
			t.Fatalf("sent %d, %v, %d in a ring of %d", n, err, len(vas), len(returned))
		}
		fits := m.Give(vas)
		if over := m.Give(vas[:1]); !fits || over || m.Drops() != 1 || m.Returned.Len() != frames {
			t.Fatalf("%v, %v, %d lost", fits, over, m.Drops())
		}
		if n := call(q); n != 0 || q.Failures() != 1 || m.Returned.Len() != frames || q.NumInFlight() != frames {
			t.Errorf("%s: %d, and the queue says %v", name, n, q.Dead())
		}
		if vas, _ := fakeport.Took(); len(vas) != 0 {
			t.Errorf("%s: the driver got %d packets", name, len(vas))
		}
		m.Free()
	}
}
