package batch

import (
	"errors"
	"slices"
	"testing"

	"github.com/atoonk/packetio"
)

// parts is a queue that gives what waits in it, as long as the NIC has a frame for each.
type parts struct {
	packetio.RxQueue
	region memory
	wait   []packetio.Desc
	free   int // frames the NIC does not have
	posted int // and those it has
}

type memory struct {
	packetio.Region
	b []byte
}

func (m memory) Bytes() []byte { return m.b }

func (q *parts) Err() error                { return nil }
func (q *parts) NumFreeFillSlots() int     { return q.free }
func (q *parts) Recycle(d []packetio.Desc) { q.free += len(d) }
func (q *parts) Region() packetio.Region   { return q.region }
func (q *parts) Fill(n int) int {
	n = min(n, q.free)
	q.free, q.posted = q.free-n, q.posted+n
	return n
}
func (q *parts) Receive(n int) []packetio.Desc {
	n = min(n, len(q.wait), q.posted)
	q.posted -= n
	got := q.wait[:n]
	q.wait = q.wait[n:]
	return got
}

// A packet in several frames is dropped whole, also where one call ends inside it.
func TestAPacketInPartsOverSeveralCalls(t *testing.T) {
	m := make([]byte, 8*64)
	for i := range m {
		m[i] = byte(i / 64)
	}
	at := func(frame int, options uint32) packetio.Desc {
		return packetio.Desc{Addr: uint64(frame * 64), Len: 60, Options: options}
	}
	const more = packetio.OptContinued
	for entries := 1; entries <= 8; entries++ {
		ring := &parts{region: memory{b: m}, free: 8, wait: []packetio.Desc{
			at(0, 0), at(1, more), at(2, more), at(3, 0), at(4, 0), at(5, more), at(6, 0), at(7, 0)}}
		q := &Rx{RxQueue: ring}
		var got []byte
		dropped := 0
		for call := 0; call < 8; call++ {
			mem, into := make([]byte, entries*64), make([]packetio.Desc, entries)
			for i := range into {
				into[i] = packetio.Desc{Addr: uint64(i * 64), Len: 64}
			}
			n, long, err := q.ReceiveInto(mem, into)
			if err != nil {
				t.Fatal(err)
			}
			if ring.free != 0 || ring.posted != 8 || call == 0 && len(ring.wait) != 8-entries {
				t.Fatalf("%d entries, call %d: the NIC has %d of 8 frames, and %d packets wait", entries, call, ring.posted, len(ring.wait))
			}
			for _, d := range into[:n] {
				got = append(got, mem[d.Addr])
			}
			dropped += long
		}
		if string(got) != "\x00\x04\x07" || dropped != 2 {
			t.Errorf("%d entries a call: packets %d and %d dropped, want 0, 4 and 7 and 2", entries, got, dropped)
		}
	}
}

// Receive may take the rest of a packet that ReceiveInto stopped inside, or the start of one
// whose rest then comes to ReceiveInto. Each packet after that is whole.
func TestReceiveBetweenThePartsOfAPacket(t *testing.T) {
	const more = packetio.OptContinued
	m := make([]byte, 4*64)
	for i := range m {
		m[i] = byte(i / 64)
	}
	for _, c := range []struct {
		options      []uint32
		receiveFirst bool
		got          string
		tooLong      int
	}{
		{[]uint32{more, 0, 0}, true, "\x02", 1},  // Receive has the start
		{[]uint32{more, 0, 0}, false, "\x02", 0}, // and here the end
	} {
		ring := &parts{region: memory{b: m}, free: 4}
		for i, o := range c.options {
			ring.wait = append(ring.wait, packetio.Desc{Addr: uint64(i * 64), Len: 60, Options: o})
		}
		q := &Rx{RxQueue: ring}
		into := func(entries int) (got []byte, tooLong int) {
			mem, to := make([]byte, 256), make([]packetio.Desc, entries)
			for i := range to {
				to[i] = packetio.Desc{Addr: uint64(i * 64), Len: 64}
			}
			n, tooLong, err := q.ReceiveInto(mem, to)
			if err != nil {
				t.Fatal(err)
			}
			for _, d := range to[:n] {
				got = append(got, mem[d.Addr])
			}
			return got, tooLong
		}
		if !c.receiveFirst {
			if got, tooLong := into(1); len(got) != 0 || tooLong != 0 {
				t.Fatalf("half a packet: %d packets, %d too long", len(got), tooLong)
			}
		}
		q.Fill(4)
		q.Recycle(q.Receive(1))
		if got, tooLong := into(4); string(got) != c.got || tooLong != c.tooLong {
			t.Errorf("Receive first %v: packets %d and %d dropped, want %d and %d", c.receiveFirst, got, tooLong, []byte(c.got), c.tooLong)
		}
	}
}

// taker is a transmit queue with a ring that has room for some packets only.
type taker struct {
	packetio.TxQueue
	room int
	sent []byte // the first byte of each packet
}

func (q *taker) Err() error { return nil }
func (q *taker) SendFunc(n int, build func(int, []byte) int) (int, error) {
	sent := 0
	for i := range n {
		b := make([]byte, 64)
		if build(i, b) == 0 {
			break
		}
		if sent < q.room {
			q.sent, sent = append(q.sent, b[0]), sent+1
		}
	}
	return sent, nil
}

// A bad entry is an error only when all before it were taken; until then the ring is full.
func TestAShortSendBeforeABadEntry(t *testing.T) {
	mem := []byte{0, 1, 2, 3, 4, 5, 6, 7}
	for _, no := range []packetio.Desc{{Addr: 8, Len: 1}, {Addr: 1, Len: 65}, {Len: 1, Options: packetio.OptContinued}} {
		mem := slices.Clone(mem)
		if no.Len == 65 { // inside the memory, and longer than a frame
			mem = append(mem, make([]byte, 64)...)
		}
		if no.Addr == 8 {
			no.Addr = uint64(len(mem))
		}
		for bad := 0; bad < 8; bad++ {
			for room := 0; room < 10; room++ {
				from := make([]packetio.Desc, 8)
				for i := range from {
					from[i] = packetio.Desc{Addr: uint64(i), Len: 1}
				}
				from[bad] = no
				q := &taker{room: room}
				n, err := Tx{q}.TransmitFrom(mem, from)
				if want := min(bad, room); n != want || string(q.sent) != string(mem[:want]) {
					t.Fatalf("entry %d is bad, room for %d: %d sent, %v", bad, room, n, q.sent)
				}
				why := packetio.ErrBadLength
				if no.Options != 0 {
					why = packetio.ErrUnsupported
				}
				if room < bad && err != nil || room >= bad && !errors.Is(err, why) {
					t.Fatalf("entry %d is bad, room for %d: %v", bad, room, err)
				}
			}
		}
	}
}
