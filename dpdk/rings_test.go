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

// received takes n packets off a queue of a device that generates them.
func received(t *testing.T, rx *dpdk.RxQueue, n int) []packetio.Desc {
	t.Helper()
	var all []packetio.Desc
	for i := 0; len(all) < n; i++ {
		if i == 1000 {
			t.Skipf("only %d packets received: this needs a device that generates them", len(all))
		}
		all = append(all, rx.Receive(n-len(all))...)
		rx.Fill(rx.NumFreeFillSlots())
	}
	for i := range all {
		all[i].Len = 60
	}
	return all
}

// Forwarding and SendFunc on one queue, over one ring and over several: the
// caller gets back what it sent, and only that.
func TestForwardAndSendFuncOnOneQueue(t *testing.T) {
	for _, rings := range []int{1, 4} {
		d, err := open(t, dpdk.WithRxQueues(2), dpdk.WithRingsPerQueue(rings))
		if err != nil {
			t.Skipf("open: %v", err)
		}
		tx := d.Tx(0)
		free := [3]int{tx.NumFreeFrames(), owned(d.Rx(0)), owned(d.Rx(1))}
		build := func(_ int, b []byte) int { return 60 }
		for round := 0; round < 100; round++ {
			sent := map[uint64]int{}
			for i := 0; i < 2; i++ {
				descs := received(t, d.Rx(i), 24)
				for _, dd := range descs {
					sent[dd.Addr/uint64(d.Region().FrameSize())] = i
				}
				if n := tx.Transmit(descs[:20]); n != 20 {
					t.Fatalf("sent %d of 20", n)
				}
				if n := tx.Transmit(descs[20:]); n != 4 {
					t.Fatalf("sent %d of 4", n)
				}
				if n, err := tx.SendFunc(16, build); n != 16 || err != nil {
					t.Fatalf("SendFunc: %d, %v", n, err)
				}
				tx.SendFunc(1, func(int, []byte) int { return 0 })
			}
			var back []packetio.Desc
			for i := 0; tx.NumInFlight() > 0 && i < 10000; i++ {
				before, flying := len(back), tx.NumInFlight()
				max := 1 + i%7
				back = tx.Reclaim(max, back)
				if done := flying - tx.NumInFlight(); done > max || len(back)-before > done {
					t.Fatalf("Reclaim(%d) dealt with %d and gave %d", max, done, len(back)-before)
				}
			}
			if len(back) != len(sent) {
				t.Fatalf("round %d: %d frames came back of %d", round, len(back), len(sent))
			}
			for _, b := range back {
				i, ok := sent[b.Addr/uint64(d.Region().FrameSize())]
				if !ok {
					t.Fatalf("round %d: %#x came back, and the caller did not send it", round, b.Addr)
				}
				d.Rx(i).Recycle([]packetio.Desc{b})
			}
		}
		if now := [3]int{tx.NumFreeFrames(), owned(d.Rx(0)), owned(d.Rx(1))}; now != free {
			t.Errorf("%d rings: %v frames at the end, and %v at the start", rings, now, free)
		}
		d.Close()
	}
}

func owned(q *dpdk.RxQueue) int { return q.NumFreeFrames() + q.NumOutstanding() }

// A caller that forwards and never asks for the frames back is stopped once the
// ring's depth of them are held, and the counter says why. After Reclaim it can
// go on, and closing the queue takes nothing from it.
func TestHeldFramesTakeUpRoom(t *testing.T) {
	d, err := open(t)
	if err != nil {
		t.Skipf("open: %v", err)
	}
	defer d.Close()
	tx, rx := d.Tx(0), d.Rx(0)
	descs := received(t, rx, 300)
	if n := tx.Transmit(descs[:200]); n != 200 {
		t.Fatalf("sent %d of 200", n)
	}
	for tx.Complete(1<<10) > 0 {
	}
	held := func() uint64 {
		st, err := tx.Stats()
		if err != nil {
			t.Fatal(err)
		}
		return st.Backend["held"]
	}
	if held() != 200 || tx.NumCompleted() != 0 || tx.NumInFlight() != 200 || tx.NumFreeSlots() != 56 {
		t.Errorf("held %d, completed %d, in flight %d, room for %d; want 200, 0, 200, 56",
			held(), tx.NumCompleted(), tx.NumInFlight(), tx.NumFreeSlots())
	}
	if n := tx.Transmit(descs[200:]); n != 56 {
		t.Errorf("sent %d with room for 56", n)
	}
	tx.Complete(1 << 10)
	if n, _ := tx.SendFunc(8, func(int, []byte) int { return 60 }); n != 0 {
		t.Errorf("SendFunc sent %d with no room", n)
	}
	if err := tx.Close(); err != nil {
		t.Fatal(err)
	}
	if n := tx.Transmit(descs[256:]); n != 0 {
		t.Errorf("a closed queue sent %d", n)
	}
	back := tx.Reclaim(1<<10, nil)
	if len(back) != 256 || held() != 0 {
		t.Errorf("%d of 256 frames came back after Close, and %d are held", len(back), held())
	}
	rx.Recycle(back)
	rx.Recycle(descs[256:])
	if st, _ := rx.Stats(); st.Backend["pool_rejected"] != 0 {
		t.Errorf("the receive queue refused %d frames", st.Backend["pool_rejected"])
	}
}

// Frames that are finished come back however busy the queue is, also to a caller
// that asks for one at a time while it sends another.
func TestOldFramesAreNotOvertaken(t *testing.T) {
	const old = 40
	for _, c := range []struct {
		name  string
		rings int
		hold  bool // Complete finds the frames before Reclaim does
	}{
		{"held", 1, true},
		{"held on another ring", 2, true},
		{"finished on another ring", 2, false},
		{"finished on another of four", 4, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			d, err := open(t, dpdk.WithRxQueues(2), dpdk.WithRingsPerQueue(c.rings), dpdk.WithFrames(4096))
			if err != nil {
				t.Skipf("open: %v", err)
			}
			defer d.Close()
			tx, a, b := d.Tx(0), d.Rx(0), d.Rx(1)
			// send uses the ring it is told to, by sending nothing on the others.
			turn := 0
			send := func(ring int, descs []packetio.Desc) {
				for ; turn%c.rings != ring; turn++ {
					tx.Transmit(nil)
				}
				turn++
				if n := tx.Transmit(descs); n != len(descs) {
					t.Fatalf("sent %d of %d", n, len(descs))
				}
				if c.hold {
					tx.Complete(1 << 10)
				}
			}
			first := received(t, a, old)
			mine := map[uint64]bool{}
			for _, f := range first {
				mine[f.Addr] = true
			}
			send(c.rings-1, first)
			// One frame comes back each time and a new one takes its place, so the
			// old ones are out after as many calls, on every ring in turn.
			for i := 0; len(mine) > 0; i++ {
				if i > (old+1)*c.rings {
					t.Fatalf("%d of %d frames have not come back after %d calls of Reclaim", len(mine), old, i)
				}
				send(0, received(t, b, 1))
				back := tx.Reclaim(1, nil)
				if len(back) != 1 {
					t.Fatalf("Reclaim(1) gave %d", len(back))
				}
				if mine[back[0].Addr] {
					delete(mine, back[0].Addr)
					a.Recycle(back)
				} else {
					b.Recycle(back)
				}
			}
		})
	}
}

// The same for Complete and the queue's own frames.
func TestCompleteLooksAtEveryRing(t *testing.T) {
	d, err := open(t, dpdk.WithRingsPerQueue(2), dpdk.WithFrames(4096))
	if err != nil {
		t.Skipf("open: %v", err)
	}
	defer d.Close()
	tx := d.Tx(0)
	send := func(n int) {
		t.Helper()
		descs := tx.Alloc(n)
		for i := range descs {
			descs[i].Len = 60
		}
		if sent := tx.Transmit(descs); sent != n {
			t.Fatalf("sent %d of %d", sent, n)
		}
	}
	tx.Transmit(nil)
	send(100) // on the second ring
	for i := 0; i < 50; i++ {
		send(2) // on the first
		if n := tx.Complete(1); n != 1 {
			t.Fatalf("Complete(1) dealt with %d", n)
		}
		tx.Transmit(nil)
	}
	tx.Transmit(nil)
	if room := tx.NumFreeSlots(); room != 256-100+25 {
		t.Errorf("after 50 calls of Complete(1) the second ring has room for %d, and had for 156", room)
	}
}
