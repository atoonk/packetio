//go:build linux && cgo && dpdk && (amd64 || arm64)

package dpdk_test

import (
	"testing"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk"
)

// A transmit queue of several rings gives every batch to the next one, whatever
// ring its frames are from. None may be lost over that: not when a batch is sent
// in two parts, as after a short Transmit, and not when two are allocated before
// either is sent.
func TestFramesSurviveATripThroughAnotherRing(t *testing.T) {
	d, err := open(t, dpdk.WithRingsPerQueue(3))
	if err != nil {
		t.Skipf("open: %v", err)
	}
	defer d.Close()
	q := d.TxQueue(0)
	free := q.NumFreeFrames()
	alloc := func(n int) []packetio.Desc {
		descs := append([]packetio.Desc(nil), q.Alloc(n)...)
		if len(descs) != n {
			t.Fatalf("allocated %d of %d: frames are missing", len(descs), n)
		}
		for i := range descs {
			descs[i].Len = 60
		}
		return descs
	}
	send := func(descs []packetio.Desc) {
		if n := q.Transmit(descs); n != len(descs) {
			t.Fatalf("sent %d of %d", n, len(descs))
		}
	}
	for i := 0; i < 200; i++ {
		one := alloc(32)
		send(one[:26])
		send(one[26:])
		a, b := alloc(16), alloc(16)
		send(a)
		send(b)
		for q.NumInFlight() > 0 && q.Complete(1<<10) > 0 {
		}
	}
	st, err := q.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if got := q.NumFreeFrames() + q.NumInFlight(); got != free {
		t.Errorf("%d frames are left of %d, with counters %+v", got, free, st)
	}
}
