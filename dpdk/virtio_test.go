//go:build linux && cgo && dpdk && (amd64 || arm64)

package dpdk_test

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk"
)

// A real driver of the awkward kind. virtio frees what it has sent only inside a
// burst with a packet in it, and only when it needs the room, so a queue that
// stops offering packets when its ring is full never sends again. That happened
// here with rings of the depth asked for or more, and not with smaller ones.
//
// It has to go on in batches too: a driver that frees one buffer for each packet
// it is offered would keep a queue alive and make it useless.
func TestVirtioGoesOnSending(t *testing.T) {
	if os.Getenv("PACKETIO_VETH_TESTS") != "1" {
		t.Skip("set PACKETIO_VETH_TESTS=1 to run: this makes a tap device")
	}
	needRoot(t)
	if _, err := os.Stat("/dev/vhost-net"); err != nil {
		t.Skip("needs /dev/vhost-net")
	}
	const batch = 32
	frame := func(b []byte) int {
		clear(b[:60])
		b[0], b[12], b[13] = 2, 0x88, 0xb5
		return 60
	}
	sendFunc := func(q *dpdk.TxQueue, _ packetio.Region) int {
		n, err := q.SendFunc(batch, func(_ int, b []byte) int { return frame(b) })
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	mem, from := make([]byte, 60), make([]packetio.Desc, batch)
	frame(mem)
	for i := range from {
		from[i].Len = 60
	}
	transmitFrom := func(q *dpdk.TxQueue, _ packetio.Region) int {
		n, err := q.TransmitFrom(mem, from)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	// As a program does that sends only when it is told there is room.
	gated := func(q *dpdk.TxQueue, r packetio.Region) int {
		q.Complete(1 << 20)
		descs := q.Alloc(min(batch, q.NumFreeSlots()))
		for i := range descs {
			descs[i].Len = uint32(frame(r.Writable(descs[i])))
		}
		n := q.Transmit(descs)
		q.Free(descs[n:])
		return n
	}
	for _, c := range []struct {
		ring, depth int
		how         string
		send        func(*dpdk.TxQueue, packetio.Region) int
	}{
		{256, 256, "SendFunc", sendFunc}, {256, 256, "NumFreeSlots", gated},
		{256, 1024, "SendFunc", sendFunc}, {1024, 1024, "SendFunc", sendFunc},
		{1024, 1024, "NumFreeSlots", gated}, {4096, 1024, "SendFunc", sendFunc},
		{256, 256, "TransmitFrom", transmitFrom}, {256, 1024, "TransmitFrom", transmitFrom},
		{1024, 1024, "TransmitFrom", transmitFrom}, {4096, 1024, "TransmitFrom", transmitFrom},
	} {
		t.Run(fmt.Sprintf("ring %d, depth %d, %s", c.ring, c.depth, c.how), func(t *testing.T) {
			d, err := dpdk.Open(fmt.Sprintf("net_virtio_user0,path=/dev/vhost-net,iface=piovirt0,queues=1,queue_size=%d", c.ring),
				dpdk.WithoutHugePages(256), dpdk.WithTxQueues(1), dpdk.WithRxQueues(1), dpdk.WithTxDepth(c.depth), dpdk.WithRxDepth(256))
			if err != nil {
				t.Skipf("open: %v", err)
			}
			defer d.Close()
			q := d.Tx(0)
			var sent, calls, empty int
			most := 200 * c.depth
			for start, last := time.Now(), time.Now(); sent < most; {
				n := c.send(q, q.Region())
				if sent += n; n > 0 {
					calls++
					last = time.Now()
				} else {
					empty++
				}
				if time.Since(last) > time.Second || time.Since(start) > 10*time.Second {
					t.Fatalf("%d of %d packets in %v: %d in flight, %d free frames, room for %d",
						sent, most, time.Since(start), q.NumInFlight(), q.NumFreeFrames(), q.NumFreeSlots())
				}
			}
			t.Logf("%d packets, %.1f in a batch, %d calls sent none", sent, float64(sent)/float64(calls), empty)
			if sent/calls < batch/4 {
				t.Errorf("%.1f packets in a batch of %d", float64(sent)/float64(calls), batch)
			}
			if err := q.Err(); err != nil {
				t.Error(err)
			}
		})
	}
}
