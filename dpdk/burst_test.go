//go:build linux && cgo && dpdk && (amd64 || arm64)

package dpdk_test

import (
	"fmt"
	"testing"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk"
)

// Go and C both name the hardware queue they work on. Every queue carries a
// different number of packets here, each way it can, and the driver's own count
// for each has to agree. It also fails if a queue was opened without its C half,
// which nothing else would show: Go does the same work, only slower.
func TestEveryQueueIsItsOwnHardwareQueue(t *testing.T) {
	needRoot(t)
	d, err := open(t, dpdk.WithTxQueues(2), dpdk.WithRingsPerQueue(2), dpdk.WithRxQueues(3),
		dpdk.WithFrames(4099))
	if err != nil {
		t.Skipf("this device does not open with several queues: %v", err)
	}
	defer d.Close()
	if d.Info().Driver != "net_null" {
		t.Skip("a real NIC also receives what others send, and may take part of a batch")
	}
	count := func() map[string]uint64 {
		m, err := d.PortXStatsMap()
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	before := count()
	if _, ok := before["tx_q3_packets"]; !ok {
		t.Skip("this driver does not count by queue")
	}
	tx, rx := dpdk.HardwareQueues(d)
	if len(tx) != 4 || len(rx) != 3 {
		t.Fatalf("%d transmit and %d receive queues, want 4 and 3", len(tx), len(rx))
	}
	want := map[string]uint64{}
	for i, q := range tx {
		if !dpdk.HasC(q) {
			t.Errorf("transmit queue %d has no Sender or no Copier", i)
		}
		inC, inGo := 1+i, 10*(1+i)
		if n := q.Transmit(alloc(t, q.Alloc(inC), inC)); n != inC {
			t.Fatalf("transmit queue %d sent %d of %d", i, n, inC)
		}
		if n, err := q.TransmitOffload(alloc(t, q.Alloc(inGo), inGo), make([]packetio.Offload, inGo)); n != inGo {
			t.Fatalf("transmit queue %d sent %d of %d with offloads: %v", i, n, inGo, err)
		}
		copies := make([]packetio.Desc, 3+i)
		for k := range copies {
			copies[k].Len = 60
		}
		if n, err := q.TransmitFrom(make([]byte, 60), copies); n != len(copies) || err != nil {
			t.Fatalf("transmit queue %d sent %d of %d copies: %v", i, n, len(copies), err)
		}
		want[fmt.Sprintf("tx_q%d_packets", i)] = uint64(inC + inGo + len(copies))
	}
	for i, q := range rx {
		if !dpdk.HasC(q) {
			t.Errorf("receive queue %d has no Receiver", i)
		}
		if into, receive, want := dpdk.OwnFrames(d, q); into != want || receive != want {
			t.Errorf("receive queue %d: C takes buffers from %d and %d, the queue has %d", i, into, receive, want)
		}
		q.Fill(256)
		n := 0
		for tries := 0; n < 32*(1+i) && tries < 1000; tries++ {
			got := q.Receive(32)
			n += len(got)
			q.Recycle(got)
			q.Fill(q.NumFreeFillSlots())
		}
		if n == 0 {
			t.Errorf("receive queue %d received nothing", i)
		}
		mem, into := make([]byte, 64*2048), make([]packetio.Desc, 64)
		for range 1 + i {
			for k := range into {
				into[k] = packetio.Desc{Addr: uint64(k) * 2048, Len: 2048}
			}
			got, _, err := q.ReceiveInto(mem, into)
			if err != nil || got == 0 {
				t.Errorf("receive queue %d: %d packets into memory, %v", i, got, err)
			}
			n += got
		}
		want[fmt.Sprintf("rx_q%d_packets", i)] = uint64(n)
	}
	after := count()
	for name, n := range want {
		if got := after[name] - before[name]; got != n {
			t.Errorf("%s: the driver counted %d, and this queue carried %d", name, got, n)
		}
	}
}

// C knows which frames are each queue's own. If it had that wrong it would refuse them
// all, and every packet would still go out, only slower.
func TestEveryQueueUsesItsFreedFramesAgain(t *testing.T) {
	needRoot(t)
	d, err := open(t, dpdk.WithTxQueues(2), dpdk.WithRingsPerQueue(2), dpdk.WithRxQueues(3), dpdk.WithFrames(4099))
	if err != nil {
		t.Skipf("this device does not open with several queues: %v", err)
	}
	defer d.Close()
	tx, _ := dpdk.HardwareQueues(d)
	for i, q := range tx {
		if inC, want := dpdk.OwnMbufs(d, q); inC != want {
			t.Errorf("transmit queue %d: C takes mbufs from %d, the queue has %d", i, inC, want)
		}
		reused := dpdk.CountReused(q)
		sent := 0
		for range 1000 {
			n, err := q.TransmitFrom(make([]byte, 60), []packetio.Desc{{Len: 60}, {Len: 60}, {Len: 60}})
			if err != nil {
				t.Fatal(err)
			}
			sent += n
		}
		if done := q.Stats.Completed.Load(); sent == 0 || done == 0 || *reused < sent/2 || dpdk.Shared(q) {
			t.Errorf("transmit queue %d sent %d, got %d back, and C used %d of them again", i, sent, done, *reused)
		}
	}
	if tx[0].Transmit(alloc(t, tx[0].Alloc(1), 1)); !dpdk.Shared(tx[0]) || dpdk.Shared(tx[1]) {
		t.Error("Transmit has to end this, for its own ring alone")
	}
}

// alloc is descs as packets of 60 bytes, and checks that there are n.
func alloc(t *testing.T, descs []packetio.Desc, n int) []packetio.Desc {
	t.Helper()
	if len(descs) != n {
		t.Fatalf("%d frames to send, want %d", len(descs), n)
	}
	descs = append([]packetio.Desc(nil), descs...)
	for i := range descs {
		descs[i].Len = 60
	}
	return descs
}
