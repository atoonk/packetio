package conform

import (
	"bytes"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/internal/batch"
)

// receivers and transmitters are the ways to copy packets with a queue: its own, if
// it has one, and the plain one that works with any queue.
func receivers(q packetio.RxQueue) map[string]packetio.BatchReceiver {
	m := map[string]packetio.BatchReceiver{"plain": &batch.Rx{RxQueue: q}}
	if r, ok := q.(packetio.BatchReceiver); ok {
		m["its own"] = r
	}
	return m
}

func transmitters(q packetio.TxQueue) map[string]packetio.BatchTransmitter {
	m := map[string]packetio.BatchTransmitter{"plain": batch.Tx{TxQueue: q}}
	if t, ok := q.(packetio.BatchTransmitter); ok {
		m["its own"] = t
	}
	return m
}

// testPacket is an Ethernet frame of 60 bytes with an ether type for experiments.
func testPacket(b []byte) int {
	clear(b[:60])
	b[0], b[12], b[13] = 2, 0x88, 0xb5
	return 60
}

const slot = 2048

// slots is n entries, each with room for most of a slot of its own.
func slots(n int) []packetio.Desc {
	into := make([]packetio.Desc, n)
	for i := range into {
		into[i] = packetio.Desc{Addr: uint64(i*slot + 64), Len: slot - 128, Options: ^uint32(0)}
	}
	return into
}

// notInside is entries that no memory of size bytes has.
func notInside(size int) []packetio.Desc {
	m := uint64(size)
	return []packetio.Desc{
		{Addr: 0, Len: 0},
		{Addr: m, Len: 1},
		{Addr: m - 60, Len: 61},
		{Addr: 0, Len: ^uint32(0)},
		{Addr: ^uint64(0), Len: 60}, // the end wraps
		{Addr: ^uint64(0) - 59, Len: 60},
		{Addr: 1 << 63, Len: 60},
		{Addr: 1<<63 - 1, Len: ^uint32(0)}, // m less both is a large number again
	}
}

func receiveInto(t *testing.T, open OpenFunc) {
	d := device(t, open)
	if d.NumRxQueues() == 0 {
		t.Skip("no receive queues")
	}
	q, tx := d.RxQueue(0), d.TxQueue(0)
	for name, r := range receivers(q) {
		t.Run(name, func(t *testing.T) {
			const most = 65
			mem := make([]byte, most*slot)
			want := make([]byte, len(mem))
			for i := range mem {
				mem[i] = byte(i * 7)
			}
			copy(want, mem)

			// An entry that is no good stops everything, wherever it is and
			// however many are before it.
			for _, n := range []int{1, 8, 65, 1000} {
				for _, at := range []int{0, n / 2, n - 1} {
					for _, no := range notInside(len(mem)) {
						into := make([]packetio.Desc, n)
						for i := range into {
							into[i] = packetio.Desc{Addr: uint64(i % most * slot), Len: slot}
						}
						into[at] = no
						was := slices.Clone(into)
						got, long, err := r.ReceiveInto(mem, into)
						if got != 0 || long != 0 || !errors.Is(err, packetio.ErrBadLength) {
							t.Fatalf("%+v as entry %d of %d: %d, %d, %v; want ErrBadLength", no, at, n, got, long, err)
						}
						if !slices.Equal(into, was) || !bytes.Equal(mem, want) {
							t.Fatalf("%+v as entry %d of %d: refused, and something was written", no, at, n)
						}
					}
				}
			}
			if n, long, err := r.ReceiveInto(nil, nil); n != 0 || long != 0 || err != nil {
				t.Fatalf("no entries: %d, %d, %v", n, long, err)
			}

			// What Receive gave out stays the caller's.
			var mine []packetio.Desc
			var bytesOfMine [][]byte
			for i := 0; i < 50 && len(mine) == 0; i++ {
				tx.SendFunc(16, func(_ int, b []byte) int { return testPacket(b) })
				q.Fill(q.NumFreeFillSlots())
				mine = slices.Clone(q.Receive(4))
			}
			for _, d := range mine {
				bytesOfMine = append(bytesOfMine, bytes.Clone(q.Region().Frame(d)))
			}

			// Many more packets than the queue has frames, without a Fill or a
			// Recycle, in calls of every size.
			total, dropped, start := 0, 0, time.Now()
			for call := 0; time.Since(start) < 300*time.Millisecond; call++ {
				tx.SendFunc(32, func(_ int, b []byte) int { return testPacket(b) })
				into := slots(call % (most + 1))
				switch call % 7 {
				case 3:
					if _, err := q.Poll(0); err != nil {
						t.Fatal(err)
					}
				case 5:
					q.NumReceived()
				}
				tooSmall := call%5 == 4
				if tooSmall {
					for i := range into {
						into[i].Len = 10
					}
				}
				was := slices.Clone(into)
				n, long, err := r.ReceiveInto(mem, into)
				if err != nil {
					t.Fatal(err)
				}
				if n < 0 || long < 0 || n+long > len(into) {
					t.Fatalf("%d packets and %d too long for %d entries", n, long, len(into))
				}
				if tooSmall && n > 0 {
					t.Fatalf("%d packets in 10 bytes each", n)
				}
				for i, d := range into {
					if i >= n && d != was[i] {
						t.Fatalf("%d packets, and entry %d is %+v, was %+v", n, i, d, was[i])
					}
					if d.Addr != was[i].Addr || d.Len == 0 || d.Len > was[i].Len ||
						i < n && d.Options&^(packetio.OptChecksumOK|packetio.OptL3ChecksumOK) != 0 {
						t.Fatalf("entry %d is %+v, was %+v", i, d, was[i])
					}
					if i < n {
						at := int(d.Addr)
						copy(want[at:at+int(d.Len)], mem[at:])
					}
				}
				if !bytes.Equal(mem, want) {
					t.Fatalf("%d packets, and bytes outside them were written", n)
				}
				total, dropped = total+n, dropped+long
			}
			for i, d := range mine {
				if !bytes.Equal(q.Region().Frame(d), bytesOfMine[i]) {
					t.Errorf("packet %d that Receive returned has changed", i)
				}
			}
			q.Recycle(mine)
			q.Fill(q.NumFreeFillSlots())
			t.Logf("%d packets, %d too long, %d kept", total, dropped, len(mine))
			if len(mine) > 0 && (total == 0 || dropped == 0) {
				t.Errorf("packets arrive here, and there were %d, and %d too long", total, dropped)
			}
			if total == 0 && !t.Failed() {
				t.Skip("NO PACKET ARRIVED on this device: only what ReceiveInto refuses was tested")
			}
		})
	}
	rs := receivers(q)
	d.Close()
	for name, r := range rs {
		into := slots(4)
		if n, long, err := r.ReceiveInto(nil, into); n != 0 || long != 0 || !errors.Is(err, packetio.ErrClosed) {
			t.Errorf("%s, closed: %d, %d, %v; want ErrClosed", name, n, long, err)
		}
		if !slices.Equal(into, slots(4)) {
			t.Errorf("%s, closed: the entries have changed", name)
		}
	}
}

func transmitFrom(t *testing.T, open OpenFunc) {
	d := device(t, open)
	q := d.TxQueue(0)
	before := q.NumFreeFrames()
	for name, x := range transmitters(q) {
		t.Run(name, func(t *testing.T) {
			const most = 70
			mem := make([]byte, most*slot)
			from := make([]packetio.Desc, most)
			for i := range from {
				testPacket(mem[i*slot+i:])
				from[i] = packetio.Desc{Addr: uint64(i*slot + i), Len: 60, Options: packetio.OptChecksumOK | 1<<20}
			}
			wasMem, wasFrom := bytes.Clone(mem), slices.Clone(from)

			// More packets than the queue has frames.
			sent, last := 0, time.Now()
			for call := 0; sent < 2*before && time.Since(last) < 200*time.Millisecond; call++ {
				n, err := x.TransmitFrom(mem, from[:call%(most+1)])
				if err != nil || n < 0 || n > call%(most+1) {
					t.Fatalf("%d of %d, %v", n, call%(most+1), err)
				}
				if n > 0 {
					sent, last = sent+n, time.Now()
				}
			}
			if sent == 0 {
				cannotRun(t, "nothing leaves this device")
			}
			if sent < 2*before {
				t.Fatalf("nothing more is sent after %d of %d packets", sent, 2*before)
			}
			if got := settle(q); got != before {
				t.Fatalf("frames unaccounted for: %d free plus in flight, want %d", got, before)
			}

			// The first bad entry ends the batch, and is only reported when it is
			// the first that was not accepted.
			no := notInside(len(mem))
			no = append(no, packetio.Desc{Addr: 0, Len: 1 << 17}) // no frame is that large
			no = append(no, packetio.Desc{Addr: 0, Len: 60, Options: packetio.OptContinued})
			for at := 0; at < 10; at++ {
				for _, d := range no {
					some := slices.Clone(from[:12])
					some[at], some[11] = d, packetio.Desc{}
					n, err := x.TransmitFrom(mem, some)
					why := packetio.ErrBadLength
					if d.Options != 0 {
						why = packetio.ErrUnsupported
					}
					if n > at || n == at && !errors.Is(err, why) || n < at && err != nil {
						t.Fatalf("entry %d is %+v: %d sent, %v", at, d, n, err)
					}
				}
			}

			// From inside SendFunc, which has frames out for its own batch.
			for round := 0; round < 50; round++ {
				if _, err := q.SendFunc(20, func(i int, b []byte) int {
					if i%8 == 3 {
						if _, err := x.TransmitFrom(mem, from[:9]); err != nil {
							t.Error(err)
						}
					}
					if round%10 == 9 && i == 12 {
						return -1
					}
					return testPacket(b)
				}); err != nil && round%10 != 9 {
					t.Fatal(err)
				}
			}
			if got := settle(q); got != before {
				t.Errorf("frames unaccounted for: %d free plus in flight, want %d", got, before)
			}
			if !bytes.Equal(mem, wasMem) || !slices.Equal(from, wasFrom) {
				t.Error("the caller's memory or entries have changed")
			}
		})
	}
	xs := transmitters(q)
	d.Close()
	for name, x := range xs {
		if n, err := x.TransmitFrom(nil, slots(4)); n != 0 || !errors.Is(err, packetio.ErrClosed) {
			t.Errorf("%s, closed: %d, %v; want ErrClosed", name, n, err)
		}
	}
}
