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

// A transmit queue sends what other queues received, as much as it is deep, and
// gets it all back.
func TestATransmitQueueHasRoomForItsDepth(t *testing.T) {
	d, err := open(t, dpdk.WithRxQueues(8), dpdk.WithTxDepth(1024), dpdk.WithFrames(1024+8*320))
	if err != nil {
		t.Skipf("open: %v", err)
	}
	defer d.Close()
	tx := d.Tx(0)
	if own := tx.NumFreeFrames(); own > 1024 {
		t.Fatalf("the queue has %d frames of its own, too many for this test", own)
	}
	var sent []packetio.Desc
	for i := 0; len(sent) < 1024; i++ {
		if i == 10000 {
			t.Skipf("only %d packets received: this needs a device that generates them", len(sent))
		}
		descs := d.Rx(i % 8).Receive(min(16, 1024-len(sent)))
		for j := range descs {
			descs[j].Len = 60
		}
		if n := tx.Transmit(descs); n != len(descs) {
			t.Fatalf("sent %d of %d with %d on their way", n, len(descs), len(sent))
		}
		sent = append(sent, descs...)
	}
	if back := tx.Reclaim(4096, nil); len(back) != len(sent) || tx.Err() != nil {
		t.Errorf("%d of %d frames came back, and the queue says %v", len(back), len(sent), tx.Err())
	}
}
