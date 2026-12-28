package conform

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math/rand"
	"slices"
	"testing"
	"time"

	"github.com/atoonk/packetio"
)

// RunCopies checks what arrives, byte for byte and in order: packets sent on one device
// and received on the other with ReceiveInto, and the other way round sent with
// TransmitFrom and received with Receive. Run cannot see that, because its device may
// lead nowhere. open returns two devices that are connected, or nil to skip.
func RunCopies(t *testing.T, open func(t *testing.T) (a, b Device)) {
	t.Helper()
	a, b := open(t)
	if a == nil || b == nil {
		cannotOpen(t)
	}
	t.Cleanup(func() { a.Close(); b.Close() })
	c := &numbers{out: a.TxQueue(0), in: b.RxQueue(0), want: make([]byte, slot)}
	c.connect(t)
	for name, r := range receivers(b.RxQueue(0)) {
		t.Run("ReceiveIntoCopies/"+name, func(t *testing.T) { c.receiveInto(t, r) })
	}
	for name, x := range transmitters(a.TxQueue(0)) {
		t.Run("TransmitFromCopies/"+name, func(t *testing.T) { c.transmitFrom(t, x) })
	}
}

// numbers sends numbered packets from one queue to the other. Each has its own bytes, and
// packets next to each other differ in length.
type numbers struct {
	out        packetio.TxQueue
	in         packetio.RxQueue
	sent, next int // the number of the next packet to send, and to arrive
	want       []byte
}

func lengthOf(number int) int { return 60 + number*37%1450 }

// numbered writes a packet, and returns its length.
func numbered(b []byte, number int) int {
	b = b[:lengthOf(number)]
	for i := range b {
		b[i] = byte(number + i*(1+number>>8))
	}
	copy(b, "\x02\x00\x00\x00\x00\x02\x02\x00\x00\x00\x00\x01\x88\xb5")
	binary.BigEndian.PutUint32(b[14:], uint32(number))
	return len(b)
}

// arrived checks that b is the packet that comes next.
func (c *numbers) arrived(t *testing.T, b []byte) {
	t.Helper()
	if want := c.want[:numbered(c.want, c.next)]; !bytes.Equal(b, want) {
		n := -1
		if len(b) >= 18 {
			n = int(binary.BigEndian.Uint32(b[14:]))
		}
		t.Fatalf("packet %d of %d bytes was to come, and %d bytes came that say packet %d:\n% x, want\n% x",
			c.next, len(want), len(b), n, b[:min(len(b), 80)], want[:min(len(want), 80)])
	}
	c.next++
}

// receive takes up to max packets with Receive, and checks them.
func (c *numbers) receive(t *testing.T, max int) {
	t.Helper()
	c.in.Fill(c.in.NumFreeFillSlots())
	descs := c.in.Receive(max)
	for _, d := range descs {
		c.arrived(t, c.in.Region().Frame(d))
	}
	c.in.Recycle(descs)
	c.in.Fill(c.in.NumFreeFillSlots())
}

// connect waits until packets get to the other side. Until then they may be lost.
func (c *numbers) connect(t *testing.T) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		c.in.Fill(c.in.NumFreeFillSlots())
		c.out.SendFunc(1, func(_ int, b []byte) int { return numbered(b, 0) })
		time.Sleep(5 * time.Millisecond)
		descs := c.in.Receive(64)
		c.in.Recycle(descs)
		if len(descs) > 0 {
			time.Sleep(50 * time.Millisecond) // for the rest of them
			for len(descs) > 0 {
				descs = c.in.Receive(64)
				c.in.Recycle(descs)
			}
			return
		}
	}
	cannotRun(t, "the two devices are not connected")
}

// send sends n packets with SendFunc.
func (c *numbers) send(t *testing.T, n int) {
	t.Helper()
	got, err := c.out.SendFunc(n, func(i int, b []byte) int { return numbered(b, c.sent+i) })
	if err != nil {
		t.Fatal(err)
	}
	c.sent += got
}

const copied = 5000 // packets in each direction

func (c *numbers) receiveInto(t *testing.T, r packetio.BatchReceiver) {
	const most = 40
	mem := make([]byte, most*slot)
	last, copies, dropped := time.Now(), 0, 0
	rand.New(rand.NewSource(1)).Read(mem)
	want := bytes.Clone(mem)
	first, stats := c.next, rxStats(t, c.in)
	for call, end := 0, c.sent+copied; c.next < max(end, c.sent); call++ {
		if c.sent < end && c.sent-c.next < 48 {
			c.send(t, 1+call%32)
		}
		was := c.next
		switch call % 5 {
		case 1:
			if _, err := c.in.Poll(0); err != nil { // what it found comes first
				t.Fatal(err)
			}
		case 2:
			c.in.NumReceived()
		case 3:
			c.receive(t, 1+call%7)
		}
		// Places in no order and at odd offsets, of which some are too small for most
		// packets.
		into := make([]packetio.Desc, call%(most+1))
		rooms := make([]int, len(into))
		for i := range into {
			rooms[i] = slot - 64
			if (call+i)%23 == 22 {
				rooms[i] = 900
			}
			into[i] = packetio.Desc{Addr: uint64((i*7+call)%most*slot + i), Len: uint32(rooms[i])}
		}
		given := slices.Clone(into)
		n, tooLong, err := r.ReceiveInto(mem, into)
		if err != nil {
			t.Fatal(err)
		}
		for i, d := range into {
			if i >= n && d != given[i] || d.Addr != given[i].Addr {
				t.Fatalf("%d packets, and entry %d is %+v, was %+v", n, i, d, given[i])
			}
			if i < n {
				if d.Options&^(packetio.OptChecksumOK|packetio.OptL3ChecksumOK) != 0 {
					t.Fatalf("entry %d has the options %#x", i, d.Options)
				}
				copy(want[d.Addr:][:d.Len], mem[d.Addr:])
			}
		}
		if !bytes.Equal(mem, want) {
			t.Fatalf("%d packets, and bytes outside them were written", n)
		}
		at := 0
		for range n + tooLong {
			if at < len(into) && lengthOf(c.next) <= rooms[at] {
				d := into[at]
				c.arrived(t, mem[d.Addr:][:d.Len])
				at++
			} else {
				c.next++
			}
		}
		if at != n {
			t.Fatalf("%d packets and %d too long, and %d of those that came fit", n, tooLong, at)
		}
		copies, dropped = copies+n, dropped+tooLong
		if c.next != was {
			last = time.Now()
		} else if time.Since(last) > 5*time.Second {
			t.Fatalf("packet %d of %d does not come", c.next, c.sent)
		}
	}
	if copies < copied/2 || dropped == 0 {
		t.Errorf("%d packets copied and %d too long", copies, dropped)
	}
	now := rxStats(t, c.in)
	c.counted(t, first, now.Packets-stats.Packets, now.Bytes-stats.Bytes)
	if packets := now.Packets - stats.Packets; now.Batches == stats.Batches || now.Batches-stats.Batches > packets {
		t.Errorf("%d batches for %d packets", now.Batches-stats.Batches, packets)
	}
}

func (c *numbers) transmitFrom(t *testing.T, x packetio.BatchTransmitter) {
	const most = 40
	const places = most + 3
	mem := make([]byte, places*slot)
	last, first := time.Now(), c.sent
	stats := txStats(t, c.out)
	for call, end := 0, c.sent+copied; c.next < max(end, c.sent); call++ {
		n := call % (most + 1)
		if c.sent-c.next >= 48 || c.sent >= end {
			n = 0
		}
		// Some batches have a packet that is refused: one outside mem, or one in two or
		// three pieces. Nothing of it may arrive, and all the others have to.
		bad, pieces, why := n, 0, error(nil)
		if call%4 == 3 && n > 0 {
			bad, pieces, why = call/4%n, 1+call/16%3, packetio.ErrUnsupported
			if pieces == 1 {
				why = packetio.ErrBadLength
			}
		}
		var from []packetio.Desc
		add := func(number int) *packetio.Desc {
			at := (len(from)*7+call)%places*slot + len(from)
			from = append(from, packetio.Desc{Addr: uint64(at), Len: uint32(numbered(mem[at:], number))})
			return &from[len(from)-1]
		}
		for i := range n {
			if i == bad {
				for piece := 1; piece < pieces; piece++ {
					add(1 << 30).Options = packetio.OptContinued
				}
				if d := add(1 << 30); pieces == 1 {
					d.Addr = uint64(len(mem))
				}
			}
			add(c.sent + i)
		}
		wasMem, wasFrom := bytes.Clone(mem), slices.Clone(from)
		for tries := 0; len(from) > 0 && tries < 3; tries++ {
			sent, err := x.TransmitFrom(mem, from)
			if !bytes.Equal(mem, wasMem) || !slices.Equal(from, wasFrom[len(wasFrom)-len(from):]) {
				t.Fatal("the caller's memory or entries have changed")
			}
			if sent > bad || sent < bad && err != nil || sent == bad && !errors.Is(err, why) {
				t.Fatalf("%d of %d entries accepted, %v; entry %d is no good: %v", sent, len(from), err, bad, why)
			}
			c.sent += sent
			from, bad = from[sent:], bad-sent
			if err != nil { // the whole packet goes, and the rest is tried again
				for from[0].Options&packetio.OptContinued != 0 {
					from = from[1:]
				}
				from = from[1:]
				bad, why = len(from), nil
			}
		}
		for i := range mem { // they are sent, and this memory is ours again
			mem[i] = 0xee
		}
		was := c.next
		c.receive(t, 64)
		if c.next != was {
			last = time.Now()
		} else if time.Since(last) > 5*time.Second {
			t.Fatalf("packet %d of %d does not come", c.next, c.sent)
		}
	}
	now := txStats(t, c.out)
	c.counted(t, first, now.Packets-stats.Packets, now.Bytes-stats.Bytes)
}

func rxStats(t *testing.T, q packetio.RxQueue) packetio.RxStats {
	t.Helper()
	s, err := q.Stats()
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func txStats(t *testing.T, q packetio.TxQueue) packetio.TxStats {
	t.Helper()
	s, err := q.Stats()
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// counted checks how much a queue has counted since packet first. All have arrived by now.
func (c *numbers) counted(t *testing.T, first int, packets, length uint64) {
	t.Helper()
	var want uint64
	for number := first; number < c.next; number++ {
		want += uint64(lengthOf(number))
	}
	if packets != uint64(c.next-first) || length != want {
		t.Errorf("%d packets of %d bytes are counted, and there were %d of %d", packets, length, c.next-first, want)
	}
}
