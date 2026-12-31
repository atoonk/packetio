//go:build linux && cgo && dpdk && (amd64 || arm64)

package eal

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk/internal/burst/fakeport"
	"github.com/atoonk/packetio/dpdk/internal/mbuf"
	"github.com/atoonk/packetio/internal/pool"
)

// ---------------------------------------------------------- a pretend card

// card is a port with a driver that a test can have do anything at the moments when a real one runs. In
// each arena it has one receive queue at most and any number of send queues.
type card struct {
	t     *testing.T
	port  Port
	seats []*seat
	rx    []*cardRx
	tx    []*cardTx
	burst int // packets that a receive queue asks for at once, or 0 for as many as ever
}

type seat struct {
	a     *Arena
	place *Place
	hold  *Hold
}

type cardRx struct {
	a       *Arena
	depth   int
	ring    []uint64
	give    int   // packets it has, for this and later bursts
	short   []int // the most that each of the next bursts gives
	refill  int   // the most it refills in a burst
	pieces  bool  // it refills as mlx5's vector receive does
	given   int   // with pieces: buffers it has had
	size    int   // of its packets
	off     int   // where they start
	asked   int   // bursts
	deliver func(mbufs []uint64, n int) int
}

type cardTx struct {
	a      *Arena
	depth  int
	ring   []uint64
	done   int // the most it frees at the start of a burst
	accept int // the most it takes in one
	asked  int
	before func(mbufs []uint64)            // at the start of a burst
	after  func(mbufs []uint64, n int) int // at its end: it took n
}

const many = 1 << 30

// newCard makes the pretend port i, with depth buffers in each ring. In every arena it has rx receive
// queues and tx send queues.
func newCard(t *testing.T, i, depth, rx, tx int, as ...*Arena) *card {
	t.Helper()
	c := &card{t: t}
	c.port = Port(fakeport.Driven(i, c))
	for _, a := range as {
		c.sit(a, depth, rx, tx)
	}
	return c
}

func (c *card) sit(a *Arena, depth, rx, tx int) *seat {
	c.t.Helper()
	b := Booking{Rx: rx, RxQueue: len(c.rx), RxMost: depth + PacketBurst, Tx: tx, TxQueue: len(c.tx), TxMost: depth, Burst: c.burst}
	place, err := a.Book(c.port, b)
	if err != nil {
		c.t.Fatal(err)
	}
	s := &seat{a: a, place: place, hold: NewHold(c.port)}
	s.hold.Add(a, place)
	c.seats = append(c.seats, s)
	for range rx {
		q := &cardRx{a: a, depth: depth, refill: many, size: 64, off: mbuf.Headroom}
		c.rx = append(c.rx, q)
		if f := s.hold.Test(func() { q.fill() }); f != nil {
			c.t.Fatal(f)
		}
	}
	for range tx {
		c.tx = append(c.tx, &cardTx{a: a, depth: depth, done: many, accept: many})
	}
	return s
}

func (q *cardRx) fill() {
	if q.pieces {
		q.fillPiece()
		return
	}
	want := min(q.depth-len(q.ring), q.refill)
	for ; want > 0; want-- { // one at a time, so that a stack that is nearly empty helps, too
		got, ok := q.a.Take(1)
		if !ok {
			return
		}
		q.ring = append(q.ring, got...)
	}
}

// fillPiece is mlx5_rx_replenish_bulk_mbuf of DPDK 23.11: all the buffers that are missing but
// four, up to the end of the ring, or none at all.
func (q *cardRx) fillPiece() {
	missing := q.depth - len(q.ring)
	if missing < min(64, (q.depth+4)/4) {
		return
	}
	n := min(missing-4, q.depth-q.given%q.depth)
	if got, ok := q.a.Take(n); ok {
		q.ring = append(q.ring, got...)
		q.given += n
	}
}

func (c *card) Receive(queue int, mbufs []uint64) int {
	q := c.rx[queue]
	q.asked++
	n := min(q.give, len(mbufs), len(q.ring))
	if len(q.short) > 0 {
		n, q.short = min(n, q.short[0]), q.short[1:]
	}
	q.give -= n
	for i, va := range q.ring[:n] {
		mbufs[i] = va
		q.a.arrive(va, q.off, q.size)
	}
	q.ring = slices.Clone(q.ring[n:])
	q.fill()
	if q.deliver != nil {
		return q.deliver(mbufs, n)
	}
	return n
}

func (c *card) Send(queue int, mbufs []uint64) int {
	q := c.tx[queue]
	q.asked++
	if q.before != nil {
		q.before(mbufs)
	}
	q.finish(q.done)
	n := min(q.accept, len(mbufs), q.depth-len(q.ring))
	q.ring = append(q.ring, mbufs[:n]...)
	if q.after != nil {
		return q.after(mbufs, n)
	}
	return n
}

// finish is the card having sent n packets, and the driver freeing them, the oldest first.
func (q *cardTx) finish(n int) {
	if n = min(n, len(q.ring)); n > 0 {
		q.a.Give(q.ring[:n])
		q.ring = slices.Clone(q.ring[n:])
	}
}

// stop has the driver free all it has, as stop and close do, and gives the places back.
func (c *card) stop() *Fault {
	c.t.Helper()
	for i, s := range c.seats {
		f := s.hold.Test(func() {
			for _, q := range c.rx {
				if q.a == s.a && len(q.ring) > 0 {
					q.a.Give(q.ring)
					q.ring = nil
				}
			}
			for _, q := range c.tx {
				if q.a == s.a {
					q.finish(many)
				}
			}
		})
		if f == nil {
			f = s.a.Unbook(s.place)
		}
		if f != nil {
			return f
		}
		c.seats[i].place = nil
	}
	return nil
}

// arrive is a packet of size bytes that the card wrote into a buffer.
func (a *Arena) arrive(va uint64, off, size int) {
	b, m := a.region.Bytes, int(va-a.region.VA)
	mbuf.PrepareTx(b, m, a.mempoolVA(), uint16(off), uint32(size))
	mbuf.SetOlFlags(b, m, 1<<1|1<<7) // it has a hash, and its checksums are good
	data := b[m+mbuf.Size+off:][:size]
	for i := range data {
		data[i] = byte(a.frameOfVA(va)) ^ byte(i)
	}
}

func (a *Arena) mempoolVA() uint64 { return mbuf.Pool(a.region.Bytes, a.layout.MbufOffset(0)) }

func (a *Arena) frameOfVA(va uint64) uint32 {
	return uint32((int(va-a.region.VA) - a.layout.ObjHeader) / a.layout.Stride)
}

func (a *Arena) vaOf(frame uint32) uint64 {
	return a.region.VA + uint64(a.layout.MbufOffset(int(frame)*a.layout.Stride))
}

// packetIn makes a packet of n bytes in a frame of the caller's.
func (a *Arena) packetIn(frame uint32, n int) uint32 {
	a.Packets()[frame] = ArenaPacket{Offset: mbuf.Headroom, Length: uint16(n)}
	return frame
}

// data is the packet in a frame, as the caller finds it.
func (a *Arena) data(frame uint32) []byte {
	p := a.Packets()[frame]
	return a.region.Bytes[int(frame)*a.layout.Stride+a.layout.ObjHeader+a.layout.MbufSize+int(p.Offset):][:p.Length]
}

var packetArenas int

func packetArena(t *testing.T, frames int) *Arena {
	t.Helper()
	start(t)
	packetArenas++
	a, err := NewArena(fmt.Sprintf("pio_p_%d", packetArenas), layoutOf(2048, gaps()[len(gaps())-1]), frames, -1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.giveBack(t) })
	return a
}

// sound checks an arena from outside: nothing is wrong, and nothing is missing.
func sound(t *testing.T, a *Arena) {
	t.Helper()
	if f := a.Audit(); f != nil {
		t.Fatalf("the arena: %v", f)
	}
}

// ends stops the cards and checks that every frame has come back, once the caller has freed its own.
func ends(t *testing.T, a *Arena, cards ...*card) {
	t.Helper()
	for _, c := range cards {
		if f := c.stop(); f != nil {
			t.Fatalf("stopping port %d: %v", c.port, f)
		}
	}
	if err := a.Free(); err != nil {
		t.Fatal(err)
	}
}

// How many bytes the last receive and the last send had.
var receivedBytes, sentBytes uint64

func receive(t *testing.T, q *ArenaRx, want int) []uint32 {
	t.Helper()
	out := make([]uint32, 256)
	n, bytes, f := q.Receive(out)
	receivedBytes = bytes
	if f != nil || n != want {
		t.Fatalf("received %d, %v, want %d", n, f, want)
	}
	return out[:n]
}

func send(t *testing.T, q *ArenaTx, descs []uint32, want int) {
	t.Helper()
	n, bad, bytes, f := q.Send(descs)
	sentBytes = bytes
	if n != want || bad != -1 || f != nil {
		t.Fatalf("sent %d of %d, bad %d, %v, want %d", n, len(descs), bad, f, want)
	}
}

// ---------------------------------------------------------------- the tests

// A packet that arrives on one card leaves by another in the same frame, with another start and length, and
// each step has the owner it should have.
func TestArenaForwards(t *testing.T) {
	a := packetArena(t, 400)
	in, out := newCard(t, 0, 64, 1, 1, a), newCard(t, 1, 64, 1, 1, a)
	rx, tx := in.seats[0].place.Rx, out.seats[0].place.Tx[0]
	level := a.Level()
	in.rx[0].give, in.rx[0].size, in.rx[0].off = 100, 90, mbuf.Headroom-4 // the driver put a tag back
	packets := a.Packets()
	for f := range packets {
		packets[f] = ArenaPacket{Offset: 1, Length: 2, Tag: 3, Options: 5, User: 4} // from the last time
	}
	rx.SetTag(0xba98)
	got := receive(t, rx, 100) // in four bursts
	sound(t, a)
	if receivedBytes != 100*90 {
		t.Errorf("%d bytes", receivedBytes)
	}
	for f, p := range packets {
		if !slices.Contains(got, uint32(f)) && p != (ArenaPacket{1, 2, 3, 5, 4}) {
			t.Fatalf("frame %d was not received, and has %+v", f, p)
		}
	}
	for i, f := range got {
		if packets[f] != (ArenaPacket{Offset: mbuf.Headroom - 4, Length: 90, Tag: 0xba98}) || a.Owner(f) != OwnerCaller {
			t.Fatalf("packet %d is %+v, and its frame has owner %d", i, packets[f], a.Owner(f))
		}
		for j, b := range a.data(f) {
			if b != byte(f)^byte(j) {
				t.Fatalf("packet %d is not what arrived", i)
			}
		}
	}
	if a.Level() != level-100 {
		t.Errorf("%d frames are left, want %d", a.Level(), level-100)
	}
	var bytes [2]uint64 // of the first 64, and of the others
	for i, f := range got {
		p := &packets[f]
		p.Offset -= uint16(i % 5) // a header more, or less
		p.Length += uint16(i % 7)
		p.Tag, p.Options, p.User = uint16(i), 1<<16-1, 1<<63+uint64(i) // which no send looks at
		bytes[i/64] += uint64(p.Length)
	}
	described := slices.Clone(packets)
	receive(t, rx, 0)
	if receivedBytes != 0 {
		t.Errorf("%d bytes, and nothing came", receivedBytes)
	}
	out.tx[0].before = func(mbufs []uint64) {
		for i, va := range mbufs {
			b, m, p := a.region.Bytes, int(va-a.region.VA), packets[got[i]]
			if got[i] != a.frameOfVA(va) || a.Owner(got[i]) != tx.Owner() {
				t.Errorf("packet %d: the driver got frame %d of owner %d", i, a.frameOfVA(va), a.Owner(got[i]))
			}
			if mbuf.DataOff(b, m) != p.Offset || mbuf.PktLen(b, m) != uint32(p.Length) || mbuf.DataLen(b, m) != p.Length ||
				mbuf.OlFlags(b, m) != 0 || mbuf.Refcnt(b, m) != 1 || mbuf.NbSegs(b, m) != 1 || mbuf.Next(b, m) != 0 {
				t.Errorf("packet %d: the driver got another one", i)
			}
		}
	}
	send(t, tx, got, 64) // the ring
	out.tx[0].before = nil
	if tx.Out() != 64 || sentBytes != bytes[0] {
		t.Errorf("%d are out, and it sent %d bytes, want %d", tx.Out(), sentBytes, bytes[0])
	}
	sound(t, a)
	send(t, tx, got[64:], 36) // it frees the first ones now
	if tx.Out() != 36 || sentBytes != bytes[1] {
		t.Errorf("%d are out, and it sent %d bytes, want %d", tx.Out(), sentBytes, bytes[1])
	}
	if !slices.Equal(packets, described) {
		t.Error("a send changed what the caller wrote")
	}
	sound(t, a)
	ends(t, a, in, out)
}

// The caller takes frames of its own, writes packets into them, and gives some back unsent.
func TestArenaCallersFrames(t *testing.T) {
	a := packetArena(t, 200)
	c := newCard(t, 0, 32, 1, 1, a)
	frames := make([]uint32, 300)
	n, f := a.Alloc(frames)
	if f != nil || n != 200-32 || a.Level() != 0 {
		t.Fatalf("got %d frames, %v, %d are left", n, f, a.Level())
	}
	if more, f := a.Alloc(frames[n:]); more != 0 || f != nil {
		t.Fatalf("%d more, %v", more, f)
	}
	sound(t, a)
	var descs []uint32
	for _, f := range frames[:20] {
		descs = append(descs, a.packetIn(f, 60))
	}
	send(t, c.seats[0].place.Tx[0], descs, 20)
	if f := a.Release(frames[20:n]); f != nil {
		t.Fatal(f)
	}
	if f := a.Release(nil); f != nil {
		t.Fatal(f)
	}
	if n, f := a.Alloc(nil); n != 0 || f != nil {
		t.Fatal(n, f)
	}
	sound(t, a)
	ends(t, a, c)
}

// An entry that cannot be sent is the caller's mistake, wherever in the batch it is: the caller is told which,
// the driver sees nothing, every frame is the caller's as before, and without it the rest goes.
func TestArenaSendTellsWhichEntryIsBad(t *testing.T) {
	a := packetArena(t, 200)
	c := newCard(t, 0, 64, 1, 1, a)
	q := c.seats[0].place.Tx[0]
	l := a.layout
	frames := make([]uint32, 9)
	a.Alloc(frames)
	for name, spoil := range map[string]func(p *ArenaPacket){
		"no bytes":          func(p *ArenaPacket) { p.Length = 0 },
		"too short":         func(p *ArenaPacket) { p.Length = 16 },
		"too long":          func(p *ArenaPacket) { p.Length = uint16(l.BufferLen() - mbuf.Headroom + 1) },
		"as long as it can": func(p *ArenaPacket) { p.Length = 1<<16 - 1 },
		"behind the buffer": func(p *ArenaPacket) { p.Offset, p.Length = uint16(l.BufferLen()), 1 },
		"far behind it":     func(p *ArenaPacket) { p.Offset = 1<<16 - 1 },
		"both at the most":  func(p *ArenaPacket) { p.Offset, p.Length = 1<<16-1, 1<<16-1 },
	} {
		for at := range frames {
			for _, f := range frames {
				a.packetIn(f, 60)
			}
			batch := slices.Clone(frames)
			spoil(&a.Packets()[frames[at]])
			asked := c.tx[0].asked
			if n, bad, bytes, f := q.Send(batch); n != 0 || bad != at || f != nil || bytes != 0 {
				t.Fatalf("%s at %d: sent %d with %d bytes, bad %d, %v", name, at, n, bytes, bad, f)
			}
			if c.tx[0].asked != asked || q.Out() != 0 {
				t.Fatalf("%s at %d: the driver was asked, or %d are out", name, at, q.Out())
			}
			for _, f := range frames {
				if a.Owner(f) != OwnerCaller {
					t.Fatalf("%s at %d: frame %d has owner %d", name, at, f, a.Owner(f))
				}
			}
			sound(t, a)
		}
	}
	// The most there is room for, at the least and the greatest start.
	room := l.BufferLen()
	a.Packets()[frames[0]] = ArenaPacket{Offset: 0, Length: uint16(room)}
	a.Packets()[frames[1]] = ArenaPacket{Offset: uint16(room - 17), Length: 17}
	send(t, q, frames[:2], 2)
	if sentBytes != uint64(room+17) {
		t.Errorf("%d bytes", sentBytes)
	}
	a.Release(frames[2:])
	ends(t, a, c)
}

// The driver takes only some, at every count: the others are the caller's, in order, and go the next time.
func TestArenaSendTakesSome(t *testing.T) {
	a := packetArena(t, 200)
	c := newCard(t, 0, 64, 1, 1, a)
	q := c.seats[0].place.Tx[0]
	for most := 0; most <= 40; most++ {
		frames := make([]uint32, 40)
		a.Alloc(frames)
		var bytes, all uint64
		for i, f := range frames {
			a.packetIn(f, 60+i)
			if all += uint64(60 + i); i < most {
				bytes = all
			}
		}
		c.tx[0].accept = most
		send(t, q, frames, most)
		if sentBytes != bytes {
			t.Fatalf("%d taken: %d bytes, want %d", most, sentBytes, bytes)
		}
		for i, f := range frames {
			if want := map[bool]uint8{true: q.Owner(), false: OwnerCaller}[i < most]; a.Owner(f) != want {
				t.Fatalf("%d taken: frame %d has owner %d, want %d", most, i, a.Owner(f), want)
			}
		}
		if q.Out() != most {
			t.Fatalf("%d taken, and %d are out", most, q.Out())
		}
		sound(t, a)
		c.tx[0].accept = many
		send(t, q, frames[most:], 40-most)
		if sentBytes != all-bytes {
			t.Fatalf("%d bytes in the rest, want %d", sentBytes, all-bytes)
		}
		if most < 40 && len(c.tx[0].ring) != 40-most {
			t.Fatalf("%d in the ring", len(c.tx[0].ring))
		}
		for i, va := range c.tx[0].ring[:40-most] {
			if a.frameOfVA(va) != frames[most+i] {
				t.Fatal("the rest is in another order")
			}
		}
		sound(t, a)
		send(t, q, nil, 0)
		c.seats[0].hold.Test(func() { c.tx[0].finish(many) })
	}
	ends(t, a, c)
}

// A driver, or the caller, breaks a rule once. It is found in the same call, for what it is, nothing of that call
// is believed, and no queue of the arena goes on. Which frame the fault names, and with which owner, is for
// TestArenaTable and TestArenaAgainstAModel.
func TestArenaPacketFaults(t *testing.T) {
	const in, out = 0, 1
	type rig struct {
		a    *Arena
		c    [2]*card
		rx   [2]*ArenaRx
		tx   [2]*ArenaTx
		mine []uint32 // the caller's
	}
	descs := func(r *rig, n int) (d []uint32) {
		for _, f := range r.mine[:n] {
			d = append(d, r.a.packetIn(f, 60))
		}
		return d
	}
	recv := func(r *rig) *Fault {
		r.c[in].rx[0].give += 8
		n, bytes, f := r.rx[in].Receive(make([]uint32, 64))
		if f != nil && (n != 0 || bytes != 0) {
			t.Errorf("%d packets of %d bytes, and a fault", n, bytes)
		}
		return f
	}
	give := func(r *rig, change func(mbufs []uint64, n int) int) *Fault {
		r.c[in].rx[0].deliver = change
		return recv(r)
	}
	snd := func(r *rig, d []uint32) *Fault {
		n, bad, bytes, f := r.tx[out].Send(d)
		if f != nil && (n != 0 || bad != -1 || bytes != 0) {
			t.Errorf("sent %d with %d bytes, bad %d, and a fault", n, bytes, bad)
		}
		return f
	}
	refuse := func(r *rig, change func(mbufs []uint64)) *Fault {
		r.c[out].tx[0].after = func(mbufs []uint64, n int) int {
			r.c[out].tx[0].ring = r.c[out].tx[0].ring[:3] // took the first 3 of 8
			change(mbufs)
			return 3
		}
		return snd(r, descs(r, 8))
	}
	mb := func(r *rig, va uint64) ([]byte, int) { return r.a.region.Bytes, int(va - r.a.region.VA) }
	for _, c := range []struct {
		name string
		want FaultReason
		do   func(r *rig) *Fault
	}{
		// Received.
		{"a packet of one buffer with another one behind it", FaultNext, func(r *rig) *Fault {
			return give(r, func(m []uint64, n int) int {
				b, at := mb(r, m[2])
				mbuf.SetNext(b, at, r.c[in].rx[0].ring[0])
				return n
			})
		}},
		{"a packet that is longer than its one buffer", FaultLength, func(r *rig) *Fault {
			return give(r, func(m []uint64, n int) int {
				b, at := mb(r, m[2])
				binary.NativeEndian.PutUint32(b[at+36:], 99) // pkt_len
				return n
			})
		}},
		{"a frame taken to send that has another one behind it", FaultNext, func(r *rig) *Fault {
			for f := range uint32(r.a.frames) {
				b, at := mb(r, r.a.vaOf(f))
				mbuf.SetNext(b, at, r.a.vaOf(1))
			}
			_, f := r.a.Alloc(make([]uint32, 1))
			return f
		}},
		{"a send that takes a receive buffer", FaultTook, func(r *rig) *Fault {
			r.c[out].tx[0].before = func([]uint64) {
				r.c[out].rx[0].depth++
				r.c[out].rx[0].fill()
			}
			return snd(r, descs(r, 1))
		}},
		{"a frame delivered twice in one burst", FaultGave, func(r *rig) *Fault {
			return give(r, func(m []uint64, n int) int { m[n-1] = m[0]; return n })
		}},
		{"a frame delivered again later", FaultGave, func(r *rig) *Fault {
			var had uint64
			give(r, func(m []uint64, n int) int { had = m[0]; return n })
			return give(r, func(m []uint64, n int) int { m[2] = had; return n })
		}},
		{"a frame delivered that lies on the stack", FaultGave, func(r *rig) *Fault {
			return give(r, func(m []uint64, n int) int {
				f := uint32(0)
				for r.a.Owner(f) != OwnerPool {
					f++
				}
				m[2] = r.a.vaOf(f)
				return n
			})
		}},
		{"a frame delivered from the other card's ring", FaultGave, func(r *rig) *Fault {
			return give(r, func(m []uint64, n int) int { m[2] = r.c[out].rx[0].ring[0]; return n })
		}},
		{"a frame delivered that is being sent", FaultGave, func(r *rig) *Fault {
			snd(r, descs(r, 4))
			return give(r, func(m []uint64, n int) int { m[n-1] = r.a.vaOf(r.mine[2]); return n })
		}},
		{"a frame delivered twice, in the second burst of a call", FaultGave, func(r *rig) *Fault {
			var had uint64
			r.c[in].rx[0].give = PacketBurst
			return give(r, func(m []uint64, n int) int {
				if had == 0 {
					had = m[0]
				} else {
					m[0] = had
				}
				return n
			})
		}},
		{"not the start of a frame delivered", FaultAlien, func(r *rig) *Fault {
			return give(r, func(m []uint64, n int) int { m[5] += 64; return n })
		}},
		{"nothing delivered", FaultAlien, func(r *rig) *Fault {
			return give(r, func(m []uint64, n int) int { m[5] = 0; return n })
		}},
		{"more delivered than asked for", FaultCount, func(r *rig) *Fault {
			return give(r, func(m []uint64, n int) int { return len(m) + 1 })
		}},
		{"a buffer delivered that others have, too", FaultShared, func(r *rig) *Fault {
			return give(r, func(m []uint64, n int) int { b, at := mb(r, m[1]); b[at+18] = 2; return n })
		}},
		{"a packet outside of its buffer", FaultElse, func(r *rig) *Fault {
			return give(r, func(m []uint64, n int) int { b, at := mb(r, m[1]); mbuf.SetOlFlags(b, at, mbuf.Elsewhere); return n })
		}},
		{"a packet longer than its buffer", FaultLength, func(r *rig) *Fault {
			return give(r, func(m []uint64, n int) int {
				b, at := mb(r, m[1])
				binary.NativeEndian.PutUint32(b[at+36:], 0xff00) // pkt_len, and data_len
				binary.NativeEndian.PutUint16(b[at+40:], 0xff00)
				return n
			})
		}},
		{"a buffer of another mempool", FaultPool, func(r *rig) *Fault {
			return give(r, func(m []uint64, n int) int { b, at := mb(r, m[1]); mbuf.SetPool(b, at, 64); return n })
		}},
		{"a chain with a wrong count", FaultSegs, func(r *rig) *Fault {
			return give(r, func(m []uint64, n int) int {
				b, at := mb(r, m[1])
				mbuf.SetNbSegs(b, at, 3)
				mbuf.SetNext(b, at, m[n-1])
				return n - 1
			})
		}},
		{"a chain that is longer than it says", FaultSegs, func(r *rig) *Fault {
			return give(r, func(m []uint64, n int) int {
				b, at := mb(r, m[1])
				mbuf.SetNbSegs(b, at, 2)
				mbuf.SetNext(b, at, m[n-1])
				b, at = mb(r, m[n-1])
				mbuf.SetNext(b, at, m[n-2])
				return n - 2
			})
		}},
		{"a chain that goes on elsewhere", FaultAlien, func(r *rig) *Fault {
			other := packetArena(t, 10)
			return give(r, func(m []uint64, n int) int {
				b, at := mb(r, m[1])
				mbuf.SetNbSegs(b, at, 2)
				mbuf.SetNext(b, at, other.vaOf(3))
				return n
			})
		}},
		{"a chain with a buffer that others have, too", FaultShared, func(r *rig) *Fault {
			return give(r, func(m []uint64, n int) int {
				b, at := mb(r, m[1])
				mbuf.SetNbSegs(b, at, 2)
				mbuf.SetNext(b, at, m[n-1])
				b, at = mb(r, m[n-1])
				b[at+18] = 2
				return n - 1
			})
		}},
		{"a chain in a circle", FaultSegs, func(r *rig) *Fault {
			return give(r, func(m []uint64, n int) int {
				b, at := mb(r, m[1])
				mbuf.SetNbSegs(b, at, 3)
				mbuf.SetNext(b, at, m[1])
				return n
			})
		}},
		// Freed.
		{"a sent frame freed twice in one go", FaultExtra, func(r *rig) *Fault {
			snd(r, descs(r, 8))
			q := r.c[out].tx[0]
			q.ring[7] = q.ring[0]
			return snd(r, descs(r, 9)[8:])
		}},
		{"a sent frame freed twice, one time each", FaultExtra, func(r *rig) *Fault {
			snd(r, descs(r, 8))
			q := r.c[out].tx[0]
			q.done, q.ring[1] = 1, q.ring[0]
			if f := snd(r, descs(r, 9)[8:]); f != nil {
				return &Fault{}
			}
			return snd(r, descs(r, 10)[9:])
		}},
		{"a receive buffer given back twice", FaultExtra, func(r *rig) *Fault {
			return r.c[in].seats[0].hold.Test(func() { v := r.c[in].rx[0].ring[:1]; r.a.Give(v); r.a.Give(v) })
		}},
		{"a receive buffer of the other card given back", FaultExtra, func(r *rig) *Fault {
			return r.c[in].seats[0].hold.Test(func() { r.a.Give(r.c[out].rx[0].ring[:1]) })
		}},
		{"a frame freed that the other card is sending", FaultExtra, func(r *rig) *Fault {
			snd(r, descs(r, 8))
			return r.c[in].seats[0].hold.Test(func() { r.a.Give(r.c[out].tx[0].ring[:1]) })
		}},
		{"the caller's frame freed by a driver", FaultExtra, func(r *rig) *Fault {
			return r.c[in].seats[0].hold.Test(func() { r.a.Give([]uint64{r.a.vaOf(r.mine[0])}) })
		}},
		{"a frame freed in the burst that refuses it, the first", FaultRefused, func(r *rig) *Fault {
			return refuse(r, func(m []uint64) { r.a.Give(m[3:4]) })
		}},
		{"a frame freed in the burst that refuses it, a later one", FaultRefused, func(r *rig) *Fault {
			return refuse(r, func(m []uint64) { r.a.Give(m[6:7]) })
		}},
		{"a refused frame freed and taken again in the same burst", FaultTook, func(r *rig) *Fault {
			return refuse(r, func(m []uint64) {
				r.a.Give(m[6:7])
				if _, ok := r.a.Take(1); ok {
					t.Error("it got a buffer")
				}
			})
		}},
		{"a refused frame replaced", FaultRefused, func(r *rig) *Fault {
			return refuse(r, func(m []uint64) { m[4] = m[5] })
		}},
		{"refused frames in another order", FaultRefused, func(r *rig) *Fault {
			return refuse(r, func(m []uint64) { m[4], m[5] = m[5], m[4] })
		}},
		{"a refused frame freed later", FaultExtra, func(r *rig) *Fault {
			if f := refuse(r, func([]uint64) {}); f != nil {
				return &Fault{}
			}
			return r.c[out].seats[0].hold.Test(func() { r.a.Give([]uint64{r.a.vaOf(r.mine[5])}) })
		}},
		{"more taken than offered", FaultCount, func(r *rig) *Fault {
			r.c[out].tx[0].after = func(m []uint64, n int) int { return len(m) + 1 }
			return snd(r, descs(r, 8))
		}},
		{"more in a send ring than it can have", FaultOver, func(r *rig) *Fault {
			r.c[out].tx[0].depth, r.c[out].tx[0].done = many, 0
			if f := snd(r, descs(r, 64)); f != nil {
				return &Fault{}
			}
			return snd(r, descs(r, 65)[64:])
		}},
		{"more in a receive ring than it can have", FaultOver, func(r *rig) *Fault {
			r.c[in].rx[0].depth = many
			return recv(r)
		}},
		{"a buffer for a card that only sends here", FaultOver, func(r *rig) *Fault {
			return newCard(t, 2, 8, 0, 1, r.a).seats[0].hold.Test(func() { r.a.Take(1) })
		}},
		{"a frame of another arena freed", FaultAlien, func(r *rig) *Fault {
			b := packetArena(t, 10)
			return r.c[in].seats[0].hold.Test(func() { r.a.Give([]uint64{b.vaOf(0)}) })
		}},
		// The caller.
		{"a frame sent twice in one batch", FaultSent, func(r *rig) *Fault {
			d := descs(r, 8)
			d[7] = d[2]
			return snd(r, d)
		}},
		{"a frame sent again while it is out", FaultSent, func(r *rig) *Fault {
			snd(r, descs(r, 8))
			r.c[out].tx[0].done = 0
			return snd(r, descs(r, 1))
		}},
		{"a frame sent after it was freed", FaultSent, func(r *rig) *Fault {
			r.a.Release(r.mine[:1])
			return snd(r, descs(r, 1))
		}},
		{"a frame sent from a receive ring", FaultSent, func(r *rig) *Fault {
			return snd(r, []uint32{r.a.packetIn(r.a.frameOfVA(r.c[in].rx[0].ring[0]), 60)})
		}},
		{"a frame sent that is none", FaultSent, func(r *rig) *Fault { return snd(r, append(descs(r, 2), 500)) }},
		{"a frame sent that cannot be one", FaultSent, func(r *rig) *Fault { return snd(r, []uint32{1<<32 - 1}) }},
		{"a frame sent that is free and has no packet", FaultSent, func(r *rig) *Fault {
			r.a.Release(r.mine[:1])
			r.a.Packets()[r.mine[0]] = ArenaPacket{}
			return snd(r, r.mine[:1])
		}},
		{"a frame sent whose buffer somebody has", FaultShared, func(r *rig) *Fault {
			b, at := mb(r, r.a.vaOf(r.mine[3]))
			b[at+18] = 2
			return snd(r, descs(r, 8))
		}},
		{"a frame sent that says it is a chain", FaultSegs, func(r *rig) *Fault {
			b, at := mb(r, r.a.vaOf(r.mine[3]))
			mbuf.SetNbSegs(b, at, 2)
			return snd(r, descs(r, 8))
		}},
		{"a frame freed twice in one call", FaultFreed, func(r *rig) *Fault {
			level := r.a.Level()
			f := r.a.Release([]uint32{r.mine[0], r.mine[1], r.mine[0]})
			if r.a.Level() != level {
				t.Errorf("%d frames on the stack, and %d before", r.a.Level(), level)
			}
			return f
		}},
		{"a frame freed twice", FaultFreed, func(r *rig) *Fault {
			r.a.Release(r.mine[:1])
			return r.a.Release(r.mine[:1])
		}},
		{"a frame freed after it was sent", FaultFreed, func(r *rig) *Fault {
			r.c[out].tx[0].done = 0
			snd(r, descs(r, 2))
			return r.a.Release(r.mine[1:2])
		}},
		{"a frame freed that is none", FaultFreed, func(r *rig) *Fault { return r.a.Release([]uint32{1 << 31}) }},
		// Ourselves.
		{"a frame of the caller's that is nobody's", FaultCensus, func(r *rig) *Fault {
			r.a.setOwner(r.mine[0], 0)
			return r.a.Audit()
		}},
		{"a frame on the stack that is not free", FaultStack, func(r *rig) *Fault {
			for f := range uint32(r.a.frames) {
				if r.a.Owner(f) == OwnerPool {
					r.a.setOwner(f, OwnerCaller)
				}
			}
			return recv(r)
		}},
		{"the caller gets a frame that is not free", FaultStack, func(r *rig) *Fault {
			for f := range uint32(r.a.frames) {
				if r.a.Owner(f) == OwnerPool {
					r.a.setOwner(f, OwnerCaller)
				}
			}
			n, f := r.a.Alloc(make([]uint32, 3))
			if n != 0 {
				t.Errorf("it got %d", n)
			}
			return f
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := &rig{a: packetArena(t, 500), mine: make([]uint32, 100)}
			for i := range r.c {
				r.c[i] = newCard(t, i, 64, 1, 1, r.a)
				r.rx[i], r.tx[i] = r.c[i].seats[0].place.Rx, r.c[i].seats[0].place.Tx[0]
			}
			if n, f := r.a.Alloc(r.mine); n != 100 || f != nil {
				t.Fatal(n, f)
			}
			sound(t, r.a)
			f := c.do(r)
			if f == nil || f.Reason != c.want {
				t.Fatalf("fault %v, want %q", f, faultText[c.want])
			}
			if s := f.Error(); f.Frame < 0 && strings.Contains(s, "frame -") || faultText[c.want] == "" {
				t.Errorf("text %q", s)
			}
			untouched(t, r.a, r.c[in], r.c[out], r.mine[20])
		})
	}
}

// untouched checks that an arena with a fault is left alone by every call: no driver is asked, no owner
// changes, and each of them says why.
func untouched(t *testing.T, a *Arena, in, out *card, mine uint32) {
	t.Helper()
	for _, c := range []*card{in, out} {
		c.rx[0].give, c.rx[0].deliver, c.tx[0].before, c.tx[0].after = 9, nil, nil, nil
	}
	why, asked := *a.Fault(), in.rx[0].asked+out.tx[0].asked
	owners := make([]uint8, a.frames)
	for f := range owners {
		owners[f] = a.Owner(uint32(f))
	}
	level := a.Level()
	b, m := a.region.Bytes, a.layout.MbufOffset(int(mine)*a.layout.Stride)
	was := string(b[m:][:mbuf.Size])
	n, _, f1 := in.seats[0].place.Rx.Receive(make([]uint32, 64))
	k, bad, _, f2 := out.seats[0].place.Tx[0].Send([]uint32{a.packetIn(mine, 77)})
	j, f3 := a.Alloc(make([]uint32, 4))
	f4 := a.Release([]uint32{mine})
	r, f5 := a.Recover([]uint32{mine})
	if n+k+j+r != 0 || bad != -1 {
		t.Errorf("received %d, sent %d, bad %d, allocated %d, recovered %d", n, k, bad, j, r)
	}
	for i, f := range []*Fault{f1, f2, f3, f4, f5} {
		if f == nil || *f != why {
			t.Errorf("call %d says %v, want %v", i, f, why)
		}
	}
	if in.rx[0].asked+out.tx[0].asked != asked {
		t.Error("a driver was asked")
	}
	for f, o := range owners {
		if a.Owner(uint32(f)) != o {
			t.Errorf("frame %d had owner %d and has %d", f, o, a.Owner(uint32(f)))
		}
	}
	if a.Level() != level || string(b[m:][:mbuf.Size]) != was {
		t.Error("the stack or an mbuf has changed")
	}
	if err := a.Free(); err == nil {
		t.Error("the memory was given back")
	}
}

// What the card says about the checksums is in the entry. Only what it has checked and found right counts.
func TestArenaChecksums(t *testing.T) {
	const l4Bad, ipBad, ipGood, l4Good = 1 << 3, 1 << 4, 1 << 7, 1 << 8 // RTE_MBUF_F_RX_...
	const all = uint16(packetio.OptL3ChecksumOK | packetio.OptChecksumOK)
	want := map[uint64]uint16{ // both bits of a kind: it has no checksum
		0: 0, ipGood: uint16(packetio.OptL3ChecksumOK), l4Good: 0, ipGood | l4Good: all,
		ipBad: 0, ipBad | l4Good: 0, ipGood | l4Bad: uint16(packetio.OptL3ChecksumOK), ipBad | l4Bad: 0,
		ipGood | ipBad | l4Good: 0, ipGood | l4Good | l4Bad: uint16(packetio.OptL3ChecksumOK),
		1 | 1<<1 | ipGood | l4Good | 1<<6: all, // it had a tag, and a hash
	}
	a := packetArena(t, 100)
	place, err := a.Book(8, Booking{Rx: 1, RxMost: 64, Checksums: true})
	if err != nil {
		t.Fatal(err)
	}
	a.Unbook(place)
	c := newCard(t, 0, 32, 1, 0, a)
	rx := c.seats[0].place.Rx
	var flags []uint64
	c.rx[0].deliver = func(m []uint64, n int) int {
		for i := range n {
			for f := range want {
				if !slices.Contains(flags, f) {
					flags = append(flags, f)
					break
				}
			}
			mbuf.SetOlFlags(a.region.Bytes, int(m[i]-a.region.VA), flags[i])
		}
		return n
	}
	c.rx[0].give = len(want)
	got := receive(t, rx, len(want))
	for i, f := range got {
		if o := a.Packets()[f].Options; o != 0 {
			t.Errorf("flags %#x: options %#x, and nobody asked", flags[i], o)
		}
	}
	a.Release(got)
	if rx.c.checksums = place.Rx.c.checksums; rx.c.checksums == 0 {
		t.Error("a booking with checksums does not ask for them")
	}
	c.rx[0].give = len(want)
	got = receive(t, rx, len(want))
	for i, f := range got {
		if o := a.Packets()[f].Options; o != want[flags[i]] {
			t.Errorf("flags %#x: options %#x, want %#x", flags[i], o, want[flags[i]])
		}
	}
	a.Release(got)
	ends(t, a, c)
}

// Packets that are not one buffer of some bytes are dropped and counted, and their buffers go back.
func TestArenaDropsOddPackets(t *testing.T) {
	a := packetArena(t, 200)
	c := newCard(t, 0, 32, 1, 1, a)
	q := c.seats[0].place.Rx
	level := a.Level()
	c.rx[0].give = 8
	c.rx[0].deliver = func(m []uint64, n int) int {
		b, at := a.region.Bytes, func(i int) int { return int(m[i] - a.region.VA) }
		mbuf.SetNbSegs(b, at(1), 3) // 1, 6 and 7 are one packet
		mbuf.SetNext(b, at(1), m[6])
		mbuf.SetNext(b, at(6), m[7])
		b[at(3)+40], b[at(3)+41] = 0, 0 // no bytes
		return 6
	}
	got := receive(t, q, 4)
	if q.Dropped() != 2 || receivedBytes != 4*64 {
		t.Errorf("%d were dropped, want 2, and %d bytes received, want %d", q.Dropped(), receivedBytes, 4*64)
	}
	sound(t, a)
	if a.Level() != level-4 {
		t.Errorf("%d frames on the stack, want %d", a.Level(), level-4)
	}
	if f := a.Release(got); f != nil {
		t.Fatal(f)
	}
	// Every buffer can be received into and sent again.
	for range 20 {
		c.rx[0].give, c.rx[0].deliver = 32, nil
		send(t, c.seats[0].place.Tx[0], receive(t, q, 32), 32)
	}
	ends(t, a, c)
}

// Offset and length have 16 bits. An arena with frames that need more is refused, and one with the longest is not.
func TestArenaLongestFrame(t *testing.T) {
	start(t)
	for _, size := range []int{1 << 16, 1 << 17} {
		l := layoutOf(size, 0)
		a, err := NewArena(fmt.Sprintf("pio_long_%d", size), l, 8, -1)
		if size > 1<<16 {
			if err == nil || !strings.Contains(err.Error(), "65535") {
				t.Fatalf("frames with room for %d: %v", l.BufferLen(), err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		c := newCard(t, 0, 4, 0, 1, a)
		var mine [1]uint32
		a.Alloc(mine[:])
		a.Packets()[mine[0]] = ArenaPacket{Length: uint16(l.BufferLen())}
		send(t, c.seats[0].place.Tx[0], mine[:], 1)
		if n := sentBytes; n != uint64(l.BufferLen()) {
			t.Errorf("sent %d bytes of %d", n, l.BufferLen())
		}
		ends(t, a, c)
	}
}

// A receive takes whole bursts only: with less room than one it asks for nothing, and it never writes
// beyond what there is room for.
func TestArenaReceiveRoom(t *testing.T) {
	a := packetArena(t, 600)
	c := newCard(t, 0, 256, 1, 0, a)
	q := c.seats[0].place.Rx
	for _, room := range []int{0, 1, PacketBurst - 1, PacketBurst, PacketBurst + 1, 2*PacketBurst - 1, 2 * PacketBurst, 100} {
		c.rx[0].give = 256
		out := make([]uint32, room+1)
		out[room] = 12345
		n, _, f := q.Receive(out[:room])
		if want := room - room%PacketBurst; f != nil || n != want || out[room] != 12345 {
			t.Errorf("room for %d: %d, %v, want %d", room, n, f, want)
		}
		if f := a.Release(out[:n]); f != nil {
			t.Fatal(f)
		}
		sound(t, a)
	}
	ends(t, a, c)
}

// A queue asks its driver for as many packets at once as was booked, and goes on as long as there is room for as many.
func TestArenaReceiveBurst(t *testing.T) {
	for _, burst := range []int{8, 16, 32} {
		a := packetArena(t, 600)
		c := newCard(t, 0, 256, 0, 1)
		c.burst = burst
		q := c.sit(a, 256, 1, 0).place.Rx
		out := make([]uint32, 256)
		for _, room := range []int{burst - 1, burst, 2*burst + 1, 64, 100} {
			c.rx[0].give, c.rx[0].asked = 256, 0
			n, _, f := q.Receive(out[:room])
			if f != nil || n != room-room%burst || c.rx[0].asked != room/burst {
				t.Errorf("%d at a time, room for %d: %d packets with %d bursts, %v", burst, room, n, c.rx[0].asked, f)
			}
			if f := a.Release(out[:n]); f != nil {
				t.Fatal(f)
			}
		}
		// Three packets less are a full burst, and four are not.
		c.rx[0].give, c.rx[0].asked, c.rx[0].short = many, 0, []int{burst - 3, burst - 4, burst}
		if n, _, f := q.Receive(out); f != nil || n != 2*burst-7 || c.rx[0].asked != 2 {
			t.Errorf("%d at a time: %d packets with %d bursts, %v", burst, n, c.rx[0].asked, f)
		} else if f := a.Release(out[:n]); f != nil {
			t.Fatal(f)
		}
		sound(t, a)
		ends(t, a, c)
	}
	a := packetArena(t, 64)
	for _, burst := range []int{-8, 4, 12, 31, 40, 64} {
		if _, err := a.Book(3, Booking{Rx: 1, RxMost: 1, Burst: burst}); err == nil || !strings.Contains(err.Error(), "in steps of 8") {
			t.Errorf("%d at a time: %v", burst, err)
		}
	}
	ends(t, a)
}

// A burst that lacks up to three packets is not the end of what waits. mlx5 gives such ones.
func TestArenaReceiveGoesOnAfterAShortBurst(t *testing.T) {
	for _, c := range []struct{ short, want []int }{
		{[]int{31, 30, 29, 32, 28, 32}, []int{31, 30, 29, 32, 28}},
		{[]int{29, 0, 32}, []int{29, 0}},
		{[]int{28, 32}, []int{28}},
		{[]int{31, 31, 31, 31, 31, 31, 31, 32, 32}, []int{31, 31, 31, 31, 31, 31, 31, 32}}, // 7 are left of 256
	} {
		a := packetArena(t, 2048)
		k := newCard(t, 0, 512, 1, 0, a)
		k.rx[0].give, k.rx[0].short = many, c.short
		want := 0
		for _, n := range c.want {
			want += n
		}
		out := make([]uint32, 256)
		n, _, f := k.seats[0].place.Rx.Receive(out)
		if f != nil || n != want || k.rx[0].asked != len(c.want) {
			t.Errorf("%v: %d packets with %d bursts, %v, want %d with %d", c.short, n, k.rx[0].asked, f, want, len(c.want))
		}
		if f := a.Release(out[:n]); f != nil {
			t.Fatal(f)
		}
		sound(t, a)
		ends(t, a, k)
	}
}

// A burst on one queue frees what another queue of the same card has sent. It is counted for the one that sent it.
func TestArenaCompletionsOfAnotherQueue(t *testing.T) {
	a := packetArena(t, 300)
	c := newCard(t, 0, 32, 1, 3, a)
	tx := c.seats[0].place.Tx
	mine := make([]uint32, 30)
	a.Alloc(mine)
	descs := make([]uint32, 30)
	for i, f := range mine {
		descs[i] = a.packetIn(f, 60)
	}
	for i := range tx {
		c.tx[i].done = 0
	}
	send(t, tx[0], descs[:10], 10)
	send(t, tx[1], descs[10:18], 8)
	c.tx[2].before = func([]uint64) {
		var mixed []uint64 // of both, by turns, in one free
		for i := range 5 {
			mixed = append(mixed, c.tx[0].ring[i], c.tx[1].ring[i])
		}
		a.Give(mixed)
		c.tx[0].ring, c.tx[1].ring = c.tx[0].ring[5:], c.tx[1].ring[5:]
	}
	send(t, tx[2], descs[18:], 12)
	for i, want := range []int{5, 3, 12} {
		if tx[i].Out() != want {
			t.Errorf("queue %d has %d out, want %d", i, tx[i].Out(), want)
		}
	}
	sound(t, a)
	ends(t, a, c)
}

// A full ring is offered another batch, and frees older frames in that burst. For that long it has a ring and a
// batch in its name.
func TestArenaFullRingGoesOn(t *testing.T) {
	a := packetArena(t, 1200)
	c := newCard(t, 0, 256, 0, 1, a)
	q := c.seats[0].place.Tx[0]
	c.tx[0].done = 0
	batch := func(n int) []uint32 {
		f := make([]uint32, n)
		if k, _ := a.Alloc(f); k != n {
			t.Fatalf("%d frames", k)
		}
		d := make([]uint32, n)
		for i := range d {
			d[i] = a.packetIn(f[i], 60)
		}
		return d
	}
	send(t, q, batch(256), 256)
	rest := batch(256)
	c.tx[0].before = func([]uint64) {
		if q.Out() != 256+len(rest) {
			t.Errorf("%d in its name during the burst", q.Out())
		}
	}
	for _, done := range []int{0, 1, 32, 200, 0, 256} {
		c.tx[0].done = done
		want := min(done, len(rest))
		send(t, q, rest, want)
		if rest = rest[want:]; q.Out() != 256 && done != 256 {
			t.Errorf("%d are out", q.Out())
		}
		sound(t, a)
	}
	if len(rest) != 0 {
		t.Errorf("%d were not sent", len(rest))
	}
	// More than a batch can be is sent in part.
	c.tx[0].before, c.tx[0].done = nil, many
	d := batch(300)
	send(t, q, d, 256)
	a.Release(d[256:])
	ends(t, a, c)
}

// The driver frees a packet that it has sent, takes the frame to receive into, and frees the packet once more.
// DPDK does not say which of the two is meant, but a burst that sends has no business with a receive ring.
func TestArenaFreedAgainAfterARefill(t *testing.T) {
	for _, late := range []string{"send", "receive"} {
		t.Run(late, func(t *testing.T) {
			a := packetArena(t, 200)
			c := newCard(t, 0, 32, 1, 2, a)
			rx, tx := c.seats[0].place.Rx, c.seats[0].place.Tx
			mine := make([]uint32, 3)
			a.Alloc(mine)
			for _, f := range mine {
				a.packetIn(f, 60)
			}
			var again uint64
			if late == "send" {
				send(t, tx[0], mine[:1], 1)
				again = c.tx[0].ring[0]
				send(t, tx[0], mine[1:2], 1) // frees the first
				c.rx[0].give = 1
				receive(t, rx, 1) // refills with it
				if !slices.Contains(c.rx[0].ring, again) {
					t.Fatal("it was not refilled with the frame that was sent")
				}
				c.tx[1].before = func([]uint64) { a.Give([]uint64{again}) }
				_, _, _, f := tx[1].Send(mine[2:])
				if f == nil || f.Reason != FaultExtra || f.Frame != int(mine[0]) {
					t.Errorf("fault %v", f)
				}
				return
			}
			// The other way round: a receive has no business with what is being sent.
			c.tx[0].done = 0
			send(t, tx[0], mine[:1], 1)
			c.rx[0].deliver = func(_ []uint64, n int) int { a.Give(c.tx[0].ring[:1]); return n }
			if _, _, f := rx.Receive(make([]uint32, 64)); f == nil || f.Reason != FaultExtra || f.Frame != int(mine[0]) {
				t.Errorf("fault %v", f)
			}
		})
	}
}

// A frame from Alloc has no packet, whatever its last owner had in it, and it is not sent before its new one says
// what is in it.
func TestArenaAllocGivesEmptyFrames(t *testing.T) {
	a := packetArena(t, 200)
	c := newCard(t, 0, 32, 1, 1, a)
	c.rx[0].give = 32
	got := receive(t, c.seats[0].place.Rx, 32)
	for _, f := range got {
		a.Packets()[f].User = 77
	}
	a.Release(got)
	mine := make([]uint32, 32)
	a.Alloc(mine)
	for _, f := range mine {
		if p := a.Packets()[f]; p != (ArenaPacket{Offset: mbuf.Headroom}) {
			t.Fatalf("frame %d has %+v", f, p)
		}
	}
	tx := c.seats[0].place.Tx[0]
	if n, bad, _, f := tx.Send(mine); n != 0 || bad != 0 || f != nil || c.tx[0].asked != 0 {
		t.Errorf("sent %d, bad %d, %v", n, bad, f)
	}
	a.Packets()[mine[0]].Length = 60 // that is all it takes
	send(t, tx, mine[:1], 1)
	a.Release(mine[1:])
	ends(t, a, c)
}

// A worker makes these calls for every batch, so none of them may leave work for the garbage collector. Receive
// and send have the same test with a device: the pretend card here allocates.
func TestArenaCallsDoNotAllocate(t *testing.T) {
	a := packetArena(t, 256)
	c := newCard(t, 0, 64, 1, 1, a)
	buf := make([]uint32, 32)
	for name, call := range map[string]func() *Fault{
		"alloc and release": func() *Fault { n, f := a.Alloc(buf); return first(f, a.Release(buf[:n])) },
		"recover":           func() *Fault { _, f := a.Recover(nil); return f },
		"audit":             func() *Fault { return a.Audit() },
	} {
		if n := testing.AllocsPerRun(100, func() {
			if f := call(); f != nil {
				t.Fatal(f)
			}
		}); n != 0 {
			t.Errorf("%s: %v allocations", name, n)
		}
	}
	ends(t, a, c)
}

func first(fs ...*Fault) *Fault {
	for _, f := range fs {
		if f != nil {
			return f
		}
	}
	return nil
}

// A driver that delivers nothing but packets that are dropped does not keep the worker for ever.
func TestArenaNothingButDrops(t *testing.T) {
	a := packetArena(t, 512)
	c := newCard(t, 0, 64, 1, 0, a)
	c.rx[0].give, c.rx[0].size = many, 0
	c.rx[0].deliver = func(_ []uint64, n int) int {
		if c.rx[0].asked > 100 {
			c.rx[0].give = 0
		}
		return n
	}
	receive(t, c.seats[0].place.Rx, 0)
	if c.rx[0].asked != 256/PacketBurst || c.seats[0].place.Rx.Dropped() != 256 {
		t.Errorf("with room for 256 the driver was asked %d times, and %d were dropped", c.rx[0].asked, c.seats[0].place.Rx.Dropped())
	}
	c.rx[0].give = 0
	ends(t, a, c)
}

// A place is known by more than its number, which the next port gets. Whoever still has an old one, or one of
// another arena, takes nobody's away and holds nobody's queues.
func TestArenaOldPlaces(t *testing.T) {
	a, b := packetArena(t, 100), packetArena(t, 100)
	first, err := a.Book(1, Booking{Tx: 1, TxMost: 1})
	if err != nil {
		t.Fatal(err)
	}
	old := *first
	if _, err := b.Book(1, Booking{Tx: 1, TxMost: 1}); err != nil { // with the same number, and the first there, too
		t.Fatal(err)
	}
	if f := a.Unbook(first); f != nil {
		t.Fatal(f)
	}
	second, err := a.Book(2, Booking{Rx: 1, RxMost: 1})
	if err != nil {
		t.Fatal(err)
	}
	h := NewHold(2)
	h.Add(a, second)
	if f := h.Test(func() {
		vas, _ := a.Take(1)
		// The new queue has the number that the closed one had.
		if was, is := first.Tx[0], second.Rx; was.Owner() != is.Owner() || was.Out() != 0 || is.Out() != 1 {
			t.Errorf("queue %d is closed and has %d frames, queue %d has %d", was.Owner(), was.Out(), is.Owner(), is.Out())
		}
		a.Give(vas)
	}); f != nil {
		t.Fatal(f)
	}
	if f := a.Unbook(&old); f != nil {
		t.Errorf("a place that was given back is not the arena's fault: %v", f)
	}
	if f := b.Unbook(second); f == nil || f.Reason != FaultPlace {
		t.Errorf("a place of another arena: %v", f)
	}
	other := *second
	other.booking = b.booked[0] // the arenas count on their own
	for name, h := range map[string]*Hold{"old": NewHold(1), "another arena's": NewHold(2)} {
		if name == "old" {
			h.Add(a, &old)
		} else {
			h.Add(b, &other)
		}
		if f := h.Test(func() { t.Errorf("%s: it ran", name) }); f == nil || f.Reason != FaultPlace {
			t.Errorf("%s: %v", name, f)
		}
	}
	if err := a.Free(); err == nil || a.Fault() != nil || b.Fault() != nil {
		t.Fatalf("the second port still has its place: %v, %v, %v", err, a.Fault(), b.Fault())
	}
	if f := a.Unbook(second); f != nil {
		t.Fatal(f)
	}
	if f := b.Unbook(b.placeAt(0)); f != nil {
		t.Fatal(f)
	}
	for _, x := range []*Arena{a, b} {
		if err := x.Free(); err != nil {
			t.Error(err)
		}
	}
}

// The audit names a frame that is not where it should be, and it looks at the free ones as the next driver will.
func TestArenaAuditLooks(t *testing.T) {
	a := packetArena(t, 100)
	mine := make([]uint32, 3)
	a.Alloc(mine) // which is where they should be
	a.setOwner(42, 0)
	if f := a.Audit(); f == nil || f.Reason != FaultCensus || f.Frame != 42 {
		t.Errorf("frame 42 is nobody's: %v", f)
	}

	a = packetArena(t, 100)
	a.Alloc(mine)
	mbuf.SetNbSegs(a.region.Bytes, a.layout.Stride*7+a.layout.ObjHeader, 2)
	if f := a.Audit(); f == nil || f.Reason != FaultCensus || f.Frame != 7 {
		t.Errorf("a free frame says that it has two segments: %v", f)
	}

	a = packetArena(t, 100)
	a.Alloc(mine)
	a.setOwner(mine[1], OwnerPool) // and it is not on the stack
	if f := a.Audit(); f == nil || f.Reason != FaultCensus || f.Frame != -1 {
		t.Errorf("the stack has one frame less than there are free ones: %v", f)
	}

	// The checked build looks after each call, and then the call has done nothing for the caller.
	if pool.Checked() {
		a = packetArena(t, 100)
		a.setOwner(0, 0) // at the bottom of the stack
		if n, f := a.Alloc(make([]uint32, 1)); f == nil || n != 0 {
			t.Errorf("%d frames, %v", n, f)
		}
		a = packetArena(t, 100)
		a.Alloc(mine)
		a.setOwner(0, 0)
		if f := a.Release(mine); f == nil {
			t.Error("no fault after a release")
		}
	}
}

// After a fault in what a driver delivered it is not asked for more, though it had a whole burst.
func TestArenaDriverIsNotAskedAfterAFault(t *testing.T) {
	a := packetArena(t, 512)
	c := newCard(t, 0, 128, 1, 1, a)
	c.rx[0].give = 96
	c.rx[0].deliver = func(m []uint64, n int) int {
		if c.rx[0].asked == 2 {
			m[31] = m[30]
		}
		return n
	}
	n, _, f := c.seats[0].place.Rx.Receive(make([]uint32, 256))
	if n != 0 || f == nil || f.Reason != FaultGave || c.rx[0].asked != 2 {
		t.Errorf("%d packets, %v, in %d bursts", n, f, c.rx[0].asked)
	}
}

// Nothing works after Free, and nothing crashes. A port that still has a place keeps the memory where it is.
func TestArenaAfterFree(t *testing.T) {
	a := packetArena(t, 100)
	c := newCard(t, 0, 32, 1, 1, a)
	rx, tx := c.seats[0].place.Rx, c.seats[0].place.Tx[0]
	c.tx[0].done = many
	if f := c.seats[0].hold.Test(func() { a.Give(c.rx[0].ring); c.rx[0].ring = nil }); f != nil {
		t.Fatal(f)
	}
	if err := a.Free(); err == nil || !strings.Contains(err.Error(), "1 of them") || a.Fault() != nil {
		t.Fatalf("with a port in it: %v, %v", err, a.Fault())
	}
	place := c.seats[0].place
	if f := a.Unbook(place); f != nil {
		t.Fatal(f)
	}
	// Another port has that place now, and keeps it when the first one is given back again.
	other, err := a.Book(5, Booking{Tx: 1, TxMost: 1})
	if err != nil {
		t.Fatal(err)
	}
	if f := a.Unbook(place); f != nil {
		t.Errorf("a place that was given back: %v", f)
	}
	if err := a.Free(); err == nil || !strings.Contains(err.Error(), "1 of them") {
		t.Fatalf("another port is in it: %v", err)
	}
	if f := a.Unbook(other); f != nil {
		t.Fatal(f)
	}
	if err := a.Free(); err != nil {
		t.Fatal(err)
	}
	n, _, f1 := rx.Receive(make([]uint32, 64))
	k, bad, _, f2 := tx.Send([]uint32{1})
	for i, f := range []*Fault{f1, f2} {
		if f == nil || f.Reason != FaultClosed {
			t.Errorf("queue %d: %v", i, f)
		}
	}
	j, f3 := a.Alloc(make([]uint32, 4))
	r, f4 := a.Recover([]uint32{1})
	for i, f := range []*Fault{f3, f4, a.Release([]uint32{1}), a.Audit(), a.Unbook(place)} {
		if f == nil || f.Reason != FaultNoArena || !strings.Contains(f.Error(), "given back") {
			t.Errorf("call %d: %v", i, f)
		}
	}
	if n+k+j+r != 0 || bad != -1 || a.Packets() != nil || a.Level() != 0 || a.Fault() != nil || rx.Out() != 0 {
		t.Errorf("%d %d %d %d, bad %d, and something is left", n, k, j, r, bad)
	}
	if p, err := a.Book(1, Booking{Tx: 1, TxMost: 1}); err == nil {
		t.Errorf("it was booked: %v", p)
	}
	if err := a.Free(); err != nil {
		t.Errorf("Free again: %v", err)
	}
}

// The arena runs dry with one card at work and every other standing still. One frame that comes back, from
// anywhere, is enough for the next packet, and in the end the ring is full again.
func TestArenaGoesOnAfterItRanDry(t *testing.T) {
	a := packetArena(t, 120)
	still, c := newCard(t, 0, 32, 1, 1, a), newCard(t, 1, 32, 1, 1, a)
	rx, tx := c.seats[0].place.Rx, c.seats[0].place.Tx[0]
	mine := make([]uint32, 120)
	n, _ := a.Alloc(mine)
	mine = mine[:n]
	for range 40 { // it receives until its ring has nothing left
		c.rx[0].give = 3
		out := make([]uint32, 64)
		k, _, f := rx.Receive(out)
		if f != nil {
			t.Fatal(f)
		}
		mine = append(mine, out[:k]...)
	}
	if len(c.rx[0].ring) != 0 || a.Level() != 0 {
		t.Fatalf("%d in the ring and %d on the stack", len(c.rx[0].ring), a.Level())
	}
	sound(t, a)
	c.rx[0].give = 0
	for i := range 50 { // single packets
		if f := a.Release(mine[:1]); f != nil {
			t.Fatal(f)
		}
		mine = mine[1:]
		receive(t, rx, 0) // nothing came, and the ring has a buffer again
		if len(c.rx[0].ring) != 1 {
			t.Fatalf("turn %d: %d buffers in the ring", i, len(c.rx[0].ring))
		}
		c.rx[0].give = 1
		got := receive(t, rx, 1)
		c.tx[0].done = many
		send(t, tx, got, 1)
		send(t, tx, []uint32{a.packetIn(mine[0], 60)}, 1) // which frees the packet
		mine = mine[1:]
		if f := c.seats[0].hold.Test(func() { c.tx[0].finish(many) }); f != nil {
			t.Fatal(f)
		}
		var back [1]uint32
		for k, _ := a.Alloc(back[:]); k == 1; k, _ = a.Alloc(back[:]) {
			mine = append(mine, back[0])
		}
		sound(t, a)
	}
	a.Release(mine)
	receive(t, rx, 0)
	if len(c.rx[0].ring) != 32 || len(still.rx[0].ring) != 32 {
		t.Errorf("%d and %d buffers in the rings", len(c.rx[0].ring), len(still.rx[0].ring))
	}
	ends(t, a, still, c)
}

// A receive queue is refilled up to its limit within a burst, while what it delivers is still in its name.
func TestArenaRefillAtTheLimit(t *testing.T) {
	a := packetArena(t, 400)
	c := newCard(t, 0, 64, 1, 0, a) // may have 64 and a burst
	q := c.seats[0].place.Rx
	for range 10 {
		c.rx[0].give = PacketBurst
		c.rx[0].deliver = func(_ []uint64, n int) int {
			if n > 0 && (q.Out() != 64+PacketBurst || n != PacketBurst) {
				t.Errorf("%d in its name during the burst that delivers %d", q.Out(), n)
			}
			return n
		}
		got := receive(t, q, PacketBurst)
		if q.Out() != 64 {
			t.Errorf("%d in its name after it", q.Out())
		}
		a.Release(got)
	}
	sound(t, a)
	ends(t, a, c)
}

// A driver takes a whole burst of buffers and has no place for them, as virtio-user does if its ring is full. They
// are back in the arena after that call, whether it brought packets or not.
func TestArenaBuffersHandedBack(t *testing.T) {
	for _, packets := range []int{0, 5} {
		a := packetArena(t, 200)
		c := newCard(t, 0, 32, 1, 0, a)
		c.rx[0].give, c.rx[0].refill = packets, 0
		level, handed := a.Level(), 0
		c.rx[0].deliver = func(_ []uint64, n int) int {
			vas, ok := a.Take(PacketBurst)
			if !ok {
				t.Error("no buffers")
				return n
			}
			a.Give(vas)
			handed++
			return n
		}
		rx := c.seats[0].place.Rx
		for range 10 {
			c.rx[0].give = packets
			got := receive(t, rx, packets)
			a.Release(got)
			c.rx[0].refill = many
			c.seats[0].hold.Test(c.rx[0].fill)
			c.rx[0].refill = 0
			sound(t, a)
		}
		if handed != 10 || a.Level() != level {
			t.Errorf("%d times, and %d frames are free of %d", handed, a.Level(), level)
		}
		ends(t, a, c)
	}
}

// A fault that comes from another thread in the middle of a burst: the call does not report success.
func TestArenaFaultDuringABurst(t *testing.T) {
	for _, dir := range []string{"receive", "send"} {
		t.Run(dir, func(t *testing.T) {
			a := packetArena(t, 300)
			in, out := newCard(t, 0, 32, 1, 1, a), newCard(t, 1, 32, 1, 1, a)
			mine := make([]uint32, 30)
			a.Alloc(mine)
			foreign := func() { ownThread(func() { a.Give([]uint64{a.vaOf(mine[0])}) }) }
			var f *Fault
			if dir == "receive" {
				in.rx[0].give = 32
				in.rx[0].deliver = func(_ []uint64, n int) int { foreign(); return n }
				var n int
				if n, _, f = in.seats[0].place.Rx.Receive(make([]uint32, 128)); n != 0 || in.rx[0].asked != 1 {
					t.Errorf("received %d in %d bursts", n, in.rx[0].asked)
				}
			} else {
				out.tx[0].after = func(_ []uint64, n int) int { foreign(); return n }
				n, bad, _, g := out.seats[0].place.Tx[0].Send([]uint32{a.packetIn(mine[1], 60)})
				if f = g; n != 0 || bad != -1 {
					t.Errorf("sent %d, bad %d", n, bad)
				}
			}
			if f == nil || f.Reason != FaultFree {
				t.Fatalf("fault %v", f)
			}
			untouched(t, a, in, out, mine[20])
		})
	}
}

// Two workers use the queues they have of one card at the same time, each with its own arena. While both are in the
// middle of a burst neither knows of the other. Two of them in one arena is a fault.
func TestArenaWorkersOfOneCard(t *testing.T) {
	a, b := packetArena(t, 300), packetArena(t, 300)
	c := newCard(t, 0, 32, 1, 1, a, b)
	var meet sync.WaitGroup
	meet.Add(2)
	var wg sync.WaitGroup
	for i, a := range []*Arena{a, b} {
		c.rx[i].give = 5
		c.rx[i].deliver = func(_ []uint64, n int) int { meet.Done(); meet.Wait(); return n }
		wg.Add(1)
		go func() {
			defer wg.Done()
			out := make([]uint32, 64)
			n, _, f := c.seats[i].place.Rx.Receive(out)
			if n != 5 || f != nil {
				t.Errorf("worker %d received %d, %v", i, n, f)
				return
			}
			if n, bad, _, f := c.seats[i].place.Tx[0].Send(out[:n]); n != 5 || bad != -1 || f != nil {
				t.Errorf("worker %d sent %d, %d, %v", i, n, bad, f)
			}
			if f := a.Audit(); f != nil {
				t.Errorf("worker %d: %v", i, f)
			}
		}()
	}
	wg.Wait()
	c.rx[0].give = 5
	c.rx[0].deliver = func(_ []uint64, n int) int {
		ownThread(func() {
			if n, _, f := c.seats[0].place.Rx.Receive(make([]uint32, 64)); n != 0 || f == nil || f.Reason != FaultBusy {
				t.Errorf("a second worker in the arena: %d, %v", n, f)
			}
		})
		return n
	}
	if n, _, f := c.seats[0].place.Rx.Receive(make([]uint32, 64)); n != 0 || f == nil || f.Reason != FaultBusy {
		t.Errorf("the first one: %d, %v", n, f)
	}
	sound(t, b)
}

// After a panic a worker names the frames that it still knows of. All others of the caller's go back to the stack. If
// what it names is not the caller's, or is there twice, nothing goes back.
func TestArenaRecover(t *testing.T) {
	build := func(t *testing.T) (*Arena, *card, []uint32) {
		a := packetArena(t, 300)
		c := newCard(t, 0, 32, 1, 1, a)
		mine := make([]uint32, 50)
		a.Alloc(mine)
		c.tx[0].done = 0
		send(t, c.seats[0].place.Tx[0], []uint32{a.packetIn(mine[49], 60)}, 1)
		return a, c, mine
	}
	a, c, mine := build(t)
	level := a.Level()
	if n, f := a.Recover(mine[:9]); n != 40 || f != nil || a.Level() != level+40 {
		t.Fatalf("%d came back, %v, and %d are on the stack", n, f, a.Level())
	}
	for i, f := range mine {
		want := OwnerPool
		if i < 9 {
			want = OwnerCaller
		} else if i == 49 {
			want = c.seats[0].place.Tx[0].Owner()
		}
		if a.Owner(f) != want {
			t.Errorf("frame %d has owner %d, want %d", i, a.Owner(f), want)
		}
	}
	sound(t, a)
	if n, f := a.Recover(nil); n != 9 || f != nil {
		t.Fatalf("%d came back, %v", n, f)
	}
	if n, f := a.Recover(nil); n != 0 || f != nil {
		t.Fatalf("%d came back, %v", n, f)
	}
	ends(t, a, c)
	for name, kept := range map[string]func(a *Arena, mine []uint32) []uint32{
		"twice":        func(_ *Arena, m []uint32) []uint32 { return []uint32{m[0], m[1], m[0]} },
		"sent":         func(_ *Arena, m []uint32) []uint32 { return []uint32{m[0], m[49]} },
		"not a frame":  func(_ *Arena, m []uint32) []uint32 { return []uint32{m[0], 300} },
		"far away":     func(_ *Arena, m []uint32) []uint32 { return []uint32{m[0], 1<<32 - 1} },
		"on the stack": func(a *Arena, m []uint32) []uint32 { a.Release(m[:1]); return m[:1] },
	} {
		t.Run(name, func(t *testing.T) {
			a, _, mine := build(t)
			k := kept(a, mine)
			level := a.Level()
			if n, f := a.Recover(k); n != 0 || f == nil || f.Reason != FaultKept {
				t.Errorf("%d came back, %v", n, f)
			}
			if a.Level() != level {
				t.Errorf("%d frames went back", a.Level()-level)
			}
		})
	}
}

// There are 253 numbers for hardware queues. One that a closed card had can be had again.
func TestArenaQueueNumbers(t *testing.T) {
	a := packetArena(t, 100)
	first, err := a.Book(1, Booking{Rx: 1, RxMost: 1, Tx: 200, TxMost: 1})
	if err != nil {
		t.Fatal(err)
	}
	second, err := a.Book(2, Booking{Tx: 52, TxMost: 1})
	if err != nil {
		t.Fatal(err)
	}
	seen := map[uint8]bool{OwnerPool: true, OwnerCaller: true, 0: true, first.Rx.Owner(): true}
	for _, q := range slices.Concat(first.Tx, second.Tx) {
		if seen[q.Owner()] {
			t.Fatalf("number %d is there twice", q.Owner())
		}
		seen[q.Owner()] = true
	}
	if len(seen) != 256 || second.Rx != nil {
		t.Errorf("%d numbers, and a receive queue that nobody wanted: %v", len(seen), second.Rx)
	}
	if p, err := a.Book(3, Booking{Tx: 1, TxMost: 1}); err == nil || !strings.Contains(err.Error(), "253") {
		t.Errorf("one more: %v, %v", p, err)
	}
	if f := a.Unbook(second); f != nil {
		t.Fatal(f)
	}
	if p, err := a.Book(3, Booking{Tx: 53, TxMost: 1}); err == nil {
		t.Errorf("53 of 52: %v", p)
	}
	if p, err := a.Book(3, Booking{Rx: 1, RxMost: 1, Tx: 52, TxMost: 1}); err == nil {
		t.Errorf("53 of 52, one of them to receive: %v", p)
	}
	third, err := a.Book(3, Booking{Rx: 1, RxMost: 1, Tx: 51, TxMost: 1})
	if err != nil {
		t.Fatal(err)
	}
	// A queue of a card that has closed does nothing any more.
	if n, bad, _, f := second.Tx[0].Send([]uint32{a.packetIn(0, 60)}); n != 0 || bad != -1 || f == nil || f.Reason != FaultClosed {
		t.Errorf("%d, %d, %v", n, bad, f)
	}
	a.Unbook(first)
	if n, _, f := first.Rx.Receive(make([]uint32, 64)); n != 0 || f == nil || f.Reason != FaultClosed {
		t.Errorf("%d, %v", n, f)
	}
	if a.Fault() != nil {
		t.Error("and that is no fault of the arena's")
	}
	a.Unbook(third)
	if err := a.Free(); err != nil {
		t.Fatal(err)
	}
}

// ---------------------------------------------------------------- the model

// What two cards and a caller can do, with few frames, from every state that this leads to. States are the same if
// each queue and the caller have as many frames as in the other: which ones, and what came before, is not tried in
// every way, and TestArenaAgainstAModel does more of that. Beside the arena runs a list of who has each frame, kept
// by the pretend cards and the caller themselves, and after each step the two must agree.
func TestArenaFromEveryCount(t *testing.T) {
	const frames, depth = 7, 2
	type step struct {
		name string
		do   func(w *world)
	}
	var steps []step
	add := func(name string, do func(w *world)) { steps = append(steps, step{name, do}) }
	for i := range 2 {
		add(fmt.Sprintf("card %d receives 1", i), func(w *world) { w.receive(i, 1, many) })
		add(fmt.Sprintf("card %d receives 2", i), func(w *world) { w.receive(i, 2, many) })
		add(fmt.Sprintf("card %d receives 1 and refills nothing", i), func(w *world) { w.receive(i, 1, 0) })
		add(fmt.Sprintf("card %d sends all, takes none, frees 1", i), func(w *world) { w.send(i, 1, 0) })
		add(fmt.Sprintf("card %d sends all, takes 1, frees 1", i), func(w *world) { w.send(i, 1, 1) })
		add(fmt.Sprintf("card %d sends all it can, frees none", i), func(w *world) { w.send(i, 0, many) })
		add(fmt.Sprintf("card %d sends all it can, frees all", i), func(w *world) { w.send(i, many, many) })
	}
	add("the caller takes 1", func(w *world) { w.alloc(1) })
	add("the caller takes all", func(w *world) { w.alloc(frames) })
	add("the caller frees its first", func(w *world) { w.release(1) })
	add("the caller frees all", func(w *world) { w.release(many) })
	add("the caller panics and knows its first", func(w *world) { w.panics(1) })

	a := packetArena(t, frames)
	w := &world{t: t, a: a}
	for i := range w.c {
		w.c[i] = newCard(t, i, depth, 1, 1, a)
	}
	seen := map[string]bool{w.state(): true}
	todo := [][]int{nil}
	runs := 0
	for len(todo) > 0 {
		path := todo[0]
		todo = todo[1:]
		for s := range steps {
			w.reset()
			w.path = nil
			for _, p := range append(slices.Clone(path), s) {
				w.path = append(w.path, steps[p].name)
				steps[p].do(w)
			}
			w.agrees()
			runs++
			if k := w.state(); !seen[k] {
				seen[k] = true
				todo = append(todo, append(slices.Clone(path), s))
			}
		}
	}
	t.Logf("%d states, %d runs", len(seen), runs)
	if len(seen) < 100 {
		t.Errorf("only %d states", len(seen))
	}
	w.reset()
	ends(t, a, w.c[0], w.c[1])

	// And a long way at random, with more of everything.
	a = packetArena(t, 300)
	w = &world{t: t, a: a}
	for i := range w.c {
		w.c[i] = newCard(t, i, 40, 1, 1, a)
	}
	r := rand.New(rand.NewPCG(1, 2))
	upTo := func(n int) int { return r.IntN(n + 1) }
	for i := range 20000 {
		w.path = []string{fmt.Sprintf("random step %d", i)}
		switch r.IntN(6) {
		case 0, 1:
			w.receive(r.IntN(2), upTo(70), upTo(70))
		case 2, 3:
			w.send(r.IntN(2), upTo(50), upTo(50))
		case 4:
			w.alloc(upTo(100))
		default:
			if r.IntN(10) == 0 {
				w.panics(upTo(20))
			} else {
				w.release(upTo(100))
			}
		}
		w.agrees()
	}
	w.reset()
	ends(t, a, w.c[0], w.c[1])
}

type world struct {
	t    *testing.T
	a    *Arena
	c    [2]*card
	mine []uint32
	path []string
}

func (w *world) must(ok bool, format string, args ...any) {
	if !ok {
		w.t.Helper()
		w.t.Fatalf("%s: %s", strings.Join(w.path, ", "), fmt.Sprintf(format, args...))
	}
}

func (w *world) receive(i, n, refill int) {
	q := w.c[i].rx[0]
	have := len(q.ring)
	q.give, q.refill = n, refill
	out := make([]uint32, 128)
	got, _, f := w.c[i].seats[0].place.Rx.Receive(out)
	w.must(f == nil, "%v", f)
	w.must(got >= min(n, have, PacketBurst) && got <= n, "received %d, and %d were there, %d in the ring", got, n, have)
	w.mine = append(w.mine, out[:got]...)
	q.give = 0
}

func (w *world) send(i, done, accept int) {
	q := w.c[i].tx[0]
	q.done, q.accept = done, accept
	var descs []uint32
	for _, f := range w.mine[:min(len(w.mine), 256)] {
		descs = append(descs, w.a.packetIn(f, 60))
	}
	room := q.depth - len(q.ring) + min(done, len(q.ring))
	n, bad, _, f := w.c[i].seats[0].place.Tx[0].Send(descs)
	w.must(f == nil && bad == -1, "%v, bad %d", f, bad)
	w.must(n == min(len(descs), accept, room) || len(descs) == 0, "sent %d of %d", n, len(descs))
	w.mine = slices.Clone(w.mine[n:])
}

func (w *world) alloc(n int) {
	level := w.a.Level()
	out := make([]uint32, n)
	got, f := w.a.Alloc(out)
	w.must(f == nil && got == min(n, level), "got %d of %d, %v", got, n, f)
	w.mine = append(w.mine, out[:got]...)
}

func (w *world) release(n int) {
	n = min(n, len(w.mine))
	f := w.a.Release(w.mine[:n])
	w.must(f == nil, "%v", f)
	w.mine = slices.Clone(w.mine[n:])
}

func (w *world) panics(kept int) {
	kept = min(kept, len(w.mine))
	n, f := w.a.Recover(w.mine[:kept])
	w.must(f == nil && n == len(w.mine)-kept, "%d came back of %d, %v", n, len(w.mine)-kept, f)
	w.mine = slices.Clone(w.mine[:kept])
}

// agrees compares who has what.
func (w *world) agrees() {
	owner := map[uint32]uint8{}
	has := func(f uint32, o uint8) {
		_, twice := owner[f]
		w.must(!twice, "frame %d is in two places", f)
		owner[f] = o
	}
	for _, c := range w.c {
		p := c.seats[0].place
		for _, va := range c.rx[0].ring {
			has(w.a.frameOfVA(va), p.Rx.Owner())
		}
		for _, va := range c.tx[0].ring {
			has(w.a.frameOfVA(va), p.Tx[0].Owner())
		}
		w.must(p.Rx.Out() == len(c.rx[0].ring) && p.Tx[0].Out() == len(c.tx[0].ring), "%d and %d are out, want %d and %d",
			p.Rx.Out(), p.Tx[0].Out(), len(c.rx[0].ring), len(c.tx[0].ring))
	}
	for _, f := range w.mine {
		has(f, OwnerCaller)
	}
	w.must(w.a.Level() == w.a.frames-len(owner), "%d on the stack, want %d", w.a.Level(), w.a.frames-len(owner))
	for f := range uint32(w.a.frames) {
		want, out := owner[f]
		if !out {
			want = OwnerPool
		}
		w.must(w.a.Owner(f) == want, "frame %d has owner %d, want %d", f, w.a.Owner(f), want)
	}
	f := w.a.Audit()
	w.must(f == nil, "%v", f)
}

// state is how many frames are where. Which ones makes no difference.
func (w *world) state() string {
	return fmt.Sprint(len(w.c[0].rx[0].ring), len(w.c[0].tx[0].ring), len(w.c[1].rx[0].ring), len(w.c[1].tx[0].ring), len(w.mine))
}

// reset goes back to two cards with full receive rings and nothing else.
func (w *world) reset() {
	w.release(many)
	for _, c := range w.c {
		q := c.rx[0]
		q.refill = many
		if f := c.seats[0].hold.Test(func() { c.tx[0].finish(many); q.fill() }); f != nil {
			w.t.Fatal(f)
		}
	}
	for _, c := range w.c { // the first may have found an empty stack
		if f := c.seats[0].hold.Test(func() { c.rx[0].fill() }); f != nil {
			w.t.Fatal(f)
		}
	}
}

// A driver that takes its buffers in pieces, and a second port that has its whole ring and sends
// nothing. As long as the program keeps no more frames than nobody has booked, receiving goes on.
// If it has kept all there are, it has to give back up to a ring of them before that.
func TestArenaRefillInPieces(t *testing.T) {
	const depth, own = 64, 40
	booked := 2*depth + PacketBurst // what the seats below book
	for _, pieces := range []bool{false, true} {
		a := packetArena(t, booked+own)
		in, out := newCard(t, 0, depth, 1, 0, a), newCard(t, 1, depth, 0, 1, a)
		rx := in.rx[0]
		rx.pieces, rx.given = pieces, depth
		out.tx[0].done = 0
		receive := func(give int) []uint32 {
			t.Helper()
			rx.give = give
			got := make([]uint32, PacketBurst)
			n, _, f := in.seats[0].place.Rx.Receive(got)
			if f != nil {
				t.Fatal(f)
			}
			return got[:n]
		}
		release := func(frames []uint32) {
			t.Helper()
			if f := a.Release(frames); f != nil {
				t.Fatal(f)
			}
		}
		for sent := 0; sent < depth; {
			got := receive(8)
			n, _, _, f := out.seats[0].place.Tx[0].Send(got)
			if f != nil {
				t.Fatal(f)
			}
			release(got[n:])
			sent += n
		}

		var kept []uint32
		last := 0
		for turn := range 2000 {
			got := receive(1 + turn%7)
			if len(got) > 0 {
				last = turn
			}
			n := min(own-len(kept), len(got))
			kept = append(kept, got[:n]...)
			release(got[n:])
		}
		if len(kept) != own || last < 1990 {
			t.Errorf("pieces %v: with %d frames kept nothing came after turn %d of 2000", pieces, len(kept), last)
		}

		for range 200 {
			kept = append(kept, receive(8)...)
		}
		if got := receive(8); len(got) != 0 {
			t.Fatalf("pieces %v: %d packets came, and the program has kept all it got", pieces, len(got))
		}
		back := 0
		for goesOn := false; !goesOn && len(kept) > 0; {
			release(kept[:1])
			kept, back = kept[1:], back+1
			goesOn = len(receive(0))+len(receive(1)) > 0
		}
		t.Logf("pieces %v: goes on after %d frames came back", pieces, back)
		if !pieces && back != 1 || pieces && (back == 1 || back > depth) {
			t.Errorf("pieces %v: goes on after %d frames came back", pieces, back)
		}
	}
}

// Go looks through what a pointer in an argument of a C call points to, and does so in each call. Of these two it is
// only spared because the arena is a type that Go does not know.
func TestArenaQueuesHaveNoPointers(t *testing.T) {
	for _, q := range []any{ArenaRx{}.c, ArenaTx{}.c} {
		for i, s := 0, reflect.TypeOf(q); i < s.NumField(); i++ {
			if f := s.Field(i); f.Name != "a" && f.Type.Kind() == reflect.Pointer {
				t.Errorf("%v.%s is a pointer", s, f.Name)
			}
		}
	}
}
