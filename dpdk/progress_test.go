//go:build linux && cgo && dpdk && (amd64 || arm64)

package dpdk

import (
	"testing"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk/internal/eal"
	"github.com/atoonk/packetio/dpdk/internal/mbuf"
	"github.com/atoonk/packetio/dpdk/internal/queue"
)

// shortDriver frees sent buffers only in a burst with a packet, and only as many
// as that burst has no room for. Everything it has is finished at once.
type shortDriver struct {
	size    int
	back    *queue.Ring
	holding []uint64
}

func (d *shortDriver) TxBurst(mbufs []uint64) int {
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

func (d *shortDriver) Poke()                {}
func (d *shortDriver) RxBurst([]uint64) int { return 0 }

// testQueue is a TxQueue of several rings over such drivers. The last frames of
// the region belong to nobody: they stand for a receive queue's.
func testQueue(t *testing.T, rings, frames, depth, others int) (*TxQueue, []*shortDriver, []packetio.Desc) {
	t.Helper()
	l := mbuf.Layout{FrameSize: 2048, ObjHeader: 64, MbufSize: mbuf.Size, Headroom: 128}
	const va = 0x7f0000000000
	total := rings*frames + others
	d := &Device{layout: l, region: &eal.Region{Bytes: make([]byte, total*l.FrameSize), VA: va}}
	d.cfg.frames = total
	for i := 0; i < total; i++ {
		f := i * l.FrameSize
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
		strangers = append(strangers, packetio.Desc{Addr: uint64(i*l.FrameSize + l.BufferOffset(0) + l.Headroom), Len: 60})
	}
	return q, drivers, strangers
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
