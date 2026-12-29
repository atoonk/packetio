//go:build linux && cgo && dpdk && (amd64 || arm64)

package queue

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"testing"
	"unsafe"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk/internal/burst"
	"github.com/atoonk/packetio/dpdk/internal/burst/fakeport"
	"github.com/atoonk/packetio/dpdk/internal/count"
	"github.com/atoonk/packetio/dpdk/internal/mbuf"
	"github.com/atoonk/packetio/internal/batch"
	"github.com/atoonk/packetio/internal/pool"
)

// The C half of the packet path is the production code in these tests, up to and
// including rte_eth_tx_burst and rte_eth_rx_burst. Only the driver behind those
// calls is pretend.

func init() {
	fakeport.Install()
	rigs["C"] = newRigC
}

// newRigC is newRig with receiving and ordinary batches done in C, which needs
// the region at the address it really has.
func newRigC(t testing.TB, frames int) *rig {
	t.Helper()
	r := newRigAt(t, frames, func(b []byte) uint64 { return uint64(uintptr(unsafe.Pointer(&b[0]))) })
	r.sender = func(r *rig, poolVA uint64) DescSender {
		return &fakeSender{burst.NewTx(fakeport.Port(), 0, r.regionVA, len(r.region), r.l, poolVA), r.pmd, r.pmd.returned[poolVA]}
	}
	r.resets = true
	r.receiver = func(r *rig) DescReceiver {
		return &fakeReceiver{c: burst.NewRx(fakeport.Port(), 0, r.regionVA, 0, len(r.region), r.l)}
	}
	r.into = func(r *rig, supply, returned *Ring) IntoReceiver {
		buf, at := supply.Raw()
		_, back := returned.Raw()
		return &fakeInto{c: burst.NewRxInto(fakeport.Port(), 0, r.regionVA, len(r.region), r.l, buf, at, back)}
	}
	return r
}

// fakeReceiver receives in C, with the queue's driver behind the pretend port.
type fakeReceiver struct {
	c *burst.Rx
	q *Rx
}

func (s *fakeReceiver) of(q *Rx) { s.q = q }

func (s *fakeReceiver) RecvDescs(out []packetio.Desc, scratch []uint64) (n, refused int, b uint64, tooMany bool) {
	receivedInC++
	fakeport.DriveRx(s.q.cfg.PMD.RxBurst)
	defer fakeport.DriveRx(nil)
	return s.c.RecvDescs(out, scratch)
}

// fakeInto is the same for ReceiveInto.
type fakeInto struct {
	c *burst.RxInto
	q *Rx
}

func (s *fakeInto) of(q *Rx) { s.q = q }

func (s *fakeInto) CopyBurst(mem []byte, into []packetio.Desc, scratch []uint64, out int) count.Into {
	receivedInC++
	fakeport.DriveRx(s.q.cfg.PMD.RxBurst)
	defer fakeport.DriveRx(nil)
	return s.c.CopyBurst(mem, into, scratch, out)
}

// fakeSender passes on to the fake driver what reached the pretend port.
type fakeSender struct {
	c        *burst.Tx
	pmd      *fakePMD
	returned *Ring
}

func (s *fakeSender) reuse(first, frames int) {
	buf, at := s.returned.Raw()
	l := s.pmd.l
	s.c.Reuse(buf, at, s.pmd.regionVA+uint64(l.MbufOffset(first*l.Stride)), frames*l.Stride)
}

// Batches C was given, so that a test can tell that it was.
var sentInC int

// Batches of SendFunc that C was given.
var framedInC int

func (s *fakeSender) SendFrames(frames []uint64, lens []uint32, scratch []uint64, c *count.Tx) (int, count.Fault) {
	framedInC++
	if s.pmd.adverse != nil {
		fakeport.Drive(s.pmd.misbehave)
		defer fakeport.Drive(nil)
		return s.c.SendFrames(frames, lens, scratch, c)
	}
	s.ready(len(frames))
	sent, fault := s.c.SendFrames(frames, lens, scratch, c)
	offered, taken := fakeport.Took()
	if len(offered) != len(frames) {
		s.pmd.fault = fmt.Errorf("%d packets were built and the driver was offered %d", len(frames), len(offered))
	}
	if got := s.pmd.TxBurst(offered); got != taken || got != sent {
		s.pmd.fault = fmt.Errorf("the driver took %d, and the queue was told %d", taken, sent)
	}
	return sent, fault
}

// Batches of TransmitFrom that C was given.
var copiedInC int

func (s *fakeSender) CopyFrames(mem []byte, from []packetio.Desc, reuse int, frames, scratch []uint64, c *count.Tx) (valid, sent int, fault count.Fault, ok bool) {
	copiedInC++
	if s.pmd.adverse != nil {
		fakeport.Drive(s.pmd.misbehave)
		defer fakeport.Drive(nil)
		head := *s.returned.head
		valid, sent, fault, ok = s.c.CopyFrames(mem, from, reuse, frames, scratch, c)
		reusedInC += int(*s.returned.head - head) // what C has really taken from the ring
		return valid, sent, fault, ok
	}
	good, n := 0, reuse+len(frames)
	for good < n && batch.CheckFrom(mem, good, from[good], uint64(s.pmd.l.MaxPacket())) == nil {
		good++
	}
	front := slices.Clone(s.returned.peek()[:reuse])
	was := s.returned.Len()
	s.ready(good)
	valid, sent, fault, ok = s.c.CopyFrames(mem, from, reuse, frames, scratch, c)
	offered, taken := fakeport.Took()
	if !ok {
		if s.returned.Len() != was || len(offered) != 0 {
			s.pmd.fault = errors.New("C refused the returned frames, and has done something")
		}
		return valid, sent, fault, ok
	}
	reusedInC += reuse
	if !slices.Equal(front, scratch[:reuse]) || s.returned.Len() != was-reuse {
		s.pmd.fault = fmt.Errorf("C took %x and left %d; the oldest were %x of %d", scratch[:reuse], s.returned.Len(), front, was)
	}
	if len(offered) != good || valid != good {
		s.pmd.fault = fmt.Errorf("%d entries were good, C found %d, and the driver was offered %d", good, valid, len(offered))
	}
	if good > 0 {
		if got := s.pmd.TxBurst(offered); got != taken || got != sent {
			s.pmd.fault = fmt.Errorf("the driver took %d, and the queue was told %d", taken, sent)
		}
	}
	return valid, sent, fault, ok
}

// ready has the pretend port take as many of n packets as the fake driver will.
func (s *fakeSender) ready(n int) {
	switch {
	case s.pmd.refuse:
		fakeport.Accept(0)
	case s.pmd.ring.size > 0:
		fakeport.Accept(s.pmd.takes(n))
	case s.pmd.accept > 0:
		fakeport.Accept(s.pmd.accept)
	default:
		fakeport.Accept(1 << 16)
	}
	fakeport.Took() // forget what an earlier test left there
}

func (s *fakeSender) SendDescs(descs []packetio.Desc, scratch []uint64, out int) (valid, sent int, n uint64, fault count.Fault) {
	if s.pmd.adverse != nil {
		sentInC++
		fakeport.Drive(s.pmd.misbehave)
		defer fakeport.Drive(nil)
		return s.c.SendDescs(descs, scratch, out)
	}
	good := len(descs)
	if s.pmd.ring.size > 0 {
		// How many the ring takes depends on how many are good. A first call that
		// the port takes nothing of tells, and leaves nothing behind.
		fakeport.Accept(0)
		fakeport.Took()
		s.c.SendDescs(descs, scratch, out)
		offered, _ := fakeport.Took()
		good = len(offered)
	}
	s.ready(good)
	sentInC++
	valid, sent, n, fault = s.c.SendDescs(descs, scratch, out)
	offered, taken := fakeport.Took()
	if len(offered) != valid {
		s.pmd.fault = fmt.Errorf("%d descriptors were good and the driver was offered %d", valid, len(offered))
	}
	if len(offered) > 0 {
		if got := s.pmd.TxBurst(offered); got != taken || got != sent {
			s.pmd.fault = fmt.Errorf("the driver took %d, and the queue was told %d", taken, sent)
		}
	}
	return valid, sent, n, fault
}

// The same batches through both, with every kind of descriptor in every place,
// must give the same answer, the same counters and the same memory.
func TestSendInCMatchesGo(t *testing.T) {
	rnd := rand.New(rand.NewSource(1))
	const frames, depth = 64, 48
	counts := map[string]int{}
	sentInC = 0
	for round := 0; round < rounds(20000); round++ {
		a, b := newRigSeeded(t, newRig, frames, int64(round)), newRigSeeded(t, newRigC, frames, int64(round))
		n := []int{0, 1, 2, 7, 8, 31, 32, 33, 48, 60}[rnd.Intn(10)]
		descs := make([]packetio.Desc, n)
		for i, f := range rnd.Perm(frames)[:n] {
			at := a.l.BufferOffset(f*a.l.Stride) + rnd.Intn(a.l.BufferLen())
			room := f*a.l.Stride + a.l.FrameSize - at
			descs[i] = packetio.Desc{Addr: uint64(at), Len: uint32(1 + rnd.Intn(room)), Options: rnd.Uint32()}
			if rnd.Intn(8) == 0 {
				descs[i].Len = uint32(room) // to the last byte
			}
		}
		if n > 0 && rnd.Intn(2) == 0 {
			d := &descs[rnd.Intn(n)]
			base := a.frameOf(d.Addr)
			switch rnd.Intn(10) {
			case 0:
				d.Len = 0
			case 1:
				d.Len = uint32(base+uint64(a.l.FrameSize)-d.Addr) + 1
			case 2:
				d.Len = ^uint32(0)
			case 3:
				d.Addr = uint64(len(a.region))
			case 4:
				d.Addr = ^uint64(0)
			case 5:
				d.Addr = base // the mempool's header
			case 6:
				d.Addr = base + uint64(a.l.BufferOffset(0)) - 1
			case 7:
				d.Addr += 1 << 40
			case 8: // behind the buffer: the gap, or the next frame's header
				d.Addr, d.Len = base+uint64(a.l.FrameSize), 1
			case 9: // the last byte before the next frame
				d.Addr, d.Len = base+uint64(a.l.Stride)-1, 2
			}
		}
		accept, refuse := rnd.Intn(40), rnd.Intn(10) == 0
		var got [2]string
		for i, r := range []*rig{a, b} {
			r.pmd.accept, r.pmd.refuse, r.pmd.watch = accept, refuse, true
			q := r.tx(t, poolB, 0, frames, depth)
			sent, _, err := q.transmit(descs, nil, q.NumFreeSlots())
			for j := range r.pmd.holding {
				r.pmd.holding[j] -= r.regionVA
			}
			got[i] = fmt.Sprintln(sent, err, r.pmd.holding, q.NumInFlight(), q.Stats.Packets.Load(),
				q.Stats.Bytes.Load(), q.Stats.Batches.Load(), q.Stats.BadDesc.Load(), q.Stats.RingFull.Load(), r.pmd.fault)
			if err != nil {
				counts["refused"]++
			}
			if sent > 0 && sent < n {
				counts["partial"]++
			}
		}
		if got[0] != got[1] {
			t.Fatalf("round %d, %+v:\nGo %sC  %s", round, descs, got[0], got[1])
		}
		// buf_addr and buf_iova differ: they are where each region is.
		for f := 0; f < frames; f++ {
			for _, r := range []*rig{a, b} {
				m := r.l.MbufOffset(f * r.l.Stride)
				clear(r.region[m : m+16])
			}
		}
		if !bytes.Equal(a.region, b.region) {
			t.Fatalf("round %d: the two left different memory behind", round)
		}
	}
	// A batch of none is not sent, and one round in ten has one.
	if sentInC < rounds(17000) {
		t.Errorf("C sent %d batches: the queue did the rest in Go", sentInC)
	}
	if counts["refused"] < rounds(1000) || counts["partial"] < rounds(1000) {
		t.Errorf("the batches did not reach every case: %v", counts)
	}
}

// newRigSeeded has something in every byte of its mbufs that sending may write.
func newRigSeeded(t testing.TB, build func(testing.TB, int) *rig, frames int, seed int64) *rig {
	r := build(t, frames)
	rnd := rand.New(rand.NewSource(seed))
	for f := 0; f < frames; f++ {
		m := r.l.MbufOffset(f * r.l.Stride)
		rnd.Read(r.region[m+16 : m+r.l.MbufSize])
	}
	return r
}

func TestSendInCDoesNotBelieveALyingDriver(t *testing.T) {
	r := newRigC(t, 8)
	tx := burst.NewTx(fakeport.Port(), 0, r.regionVA, len(r.region), r.l, poolA)
	fakeport.Lie(true)
	defer fakeport.Lie(false)
	d := []packetio.Desc{{Addr: uint64(r.l.DataStart()), Len: 60}}
	if valid, sent, n, fault := tx.SendDescs(d, make([]uint64, 1), 0); valid != 1 || sent != 0 || n != 0 || fault != count.TooMany {
		t.Errorf("%d good, %d sent, %d bytes, fault %d; want 1, 0, 0 and %d", valid, sent, n, fault, count.TooMany)
	}
}

func TestSendInCDoesNotAllocate(t *testing.T) {
	q, descs, back := benchQueue(t, true, 32)
	if n := testing.AllocsPerRun(1000, func() {
		var onStack [32]packetio.Desc
		copy(onStack[:], descs)
		q.Transmit(onStack[:])
		back()
	}); n != 0 {
		t.Errorf("%v allocations a batch", n)
	}
}

// goBurst is what the real driver interface does for a queue without a Sender:
// one call into C for the burst alone.
type goBurst struct{ *fakePMD }

func (goBurst) TxBurst(mbufs []uint64) int { return fakeport.Burst(mbufs) }

// benchQueue is a queue, a batch to send on it, and what takes the batch back
// from the driver, which is the same work for both ways of sending.
func benchQueue(t testing.TB, inC bool, n int) (q *Tx, descs []packetio.Desc, back func()) {
	const frames = 1024
	fakeport.Accept(1 << 16)
	r := newRigC(t, frames)
	r.sender = nil
	if inC {
		r.sender = func(*rig, uint64) DescSender {
			return burst.NewTx(fakeport.Port(), 0, r.regionVA, len(r.region), r.l, poolA)
		}
	}
	q = r.tx(t, poolA, 0, frames, 1024)
	q.cfg.PMD = goBurst{r.pmd}
	descs = make([]packetio.Desc, n)
	at := 0
	next := func() { // a queue goes round its frames, so the mbufs are not in L1
		for i := range descs {
			descs[i] = packetio.Desc{Addr: uint64(at*r.l.Stride + r.l.DataStart()), Len: 60}
			at = (at + 1) % frames
		}
	}
	next()
	return q, descs, func() { q.Stats.InFlight.Add(-int64(n)); next() }
}

func BenchmarkTransmit(b *testing.B) {
	for _, n := range []int{1, 4, 8, 32, 64, 256} {
		for _, inC := range []bool{false, true} {
			name := map[bool]string{false: "Go", true: "C"}[inC]
			b.Run(fmt.Sprintf("batch=%d/%s", n, name), func(b *testing.B) {
				q, descs, back := benchQueue(b, inC, n)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if q.Transmit(descs) != n {
						b.Fatal("short")
					}
					back()
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/pkt")
			})
		}
	}
}

// What a driver says about checksums means the same in C. The comparison below
// would not find a mistake that both make.
func TestReceiveInCReportsLengthAndChecksums(t *testing.T) {
	testLengthAndChecksums(t, newRigC(t, 64))
}

// The same received mbufs through both, with every field a driver writes at
// random, must give the same packets, counters and free list.
func TestReceiveInCMatchesGo(t *testing.T) {
	const frames = 64
	rnd := rand.New(rand.NewSource(2))
	a, b := newRig(t, frames), newRigC(t, frames)
	counts := map[string]uint64{}
	for round := 0; round < rounds(20000); round++ {
		n, ask := rnd.Intn(49), 1+rnd.Intn(60)
		if rnd.Intn(12) == 0 {
			n = 0 // an idle queue
		}
		seed := rnd.Int63()
		var got [2]string
		for i, r := range []*rig{a, b} {
			q := r.rx(t, poolA, 0, frames, 48)
			q.pool.Pop(frames, nil) // all of them are the driver's
			q.outstanding.Store(frames)
			for k := range q.descs[:cap(q.descs)] { // what the last receive left
				q.descs[:cap(q.descs)][k] = packetio.Desc{Addr: ^uint64(0), Len: ^uint32(0), Options: ^uint32(0)}
			}
			rnd := rand.New(rand.NewSource(seed))
			vas := make([]uint64, n)
			perm := rnd.Perm(frames)
			for k := range vas {
				vas[k] = r.wild(rnd, perm[k]*r.l.Stride)
			}
			fakeport.Give(vas)
			q.cfg.PMD = &listPMD{vas: vas}
			if q.cfg.Receiver != nil {
				q.cfg.Receiver = &countingReceiver{c: q.cfg.Receiver.(*fakeReceiver).c}
			}
			descs := q.Receive(ask)
			s := &q.Stats
			if i == 1 {
				// C leaves to Go what has to be refused and nothing else.
				// If it left more, the results would still be right.
				c, bad := q.cfg.Receiver.(*countingReceiver), s.Chained.Load()+s.BadLen.Load()+s.Foreign.Load()
				if c.calls != 1 || uint64(c.refused) != bad || uint64(c.n) != s.Packets.Load() {
					t.Fatalf("round %d: %d calls into C described %d packets and left %d; want 1, %d and %d",
						round, c.calls, c.n, c.refused, s.Packets.Load(), bad)
				}
			}
			// Which foreign address is reported does depend on where the
			// region is.
			got[i] = fmt.Sprintln(descs, descs == nil, q.pool.Pop(frames, nil), q.NumOutstanding(), q.Dead() != nil,
				s.Packets.Load(), s.Bytes.Load(), s.Batches.Load(), s.Chained.Load(), s.BadLen.Load(), s.Foreign.Load())
			if descs == nil {
				counts["nothing"]++
			}
			counts["packets"] += s.Packets.Load()
			counts["chained"] += s.Chained.Load()
			counts["bad length"] += s.BadLen.Load()
			counts["foreign"] += s.Foreign.Load()
		}
		if got[0] != got[1] {
			t.Fatalf("round %d:\nGo %sC  %s", round, got[0], got[1])
		}
	}
	for _, k := range []string{"packets", "chained", "bad length", "foreign", "nothing"} {
		if counts[k] < uint64(rounds(1000)) {
			t.Errorf("only %d %s", counts[k], k)
		}
	}
}

// countingReceiver counts what C did with a batch.
type countingReceiver struct {
	c                 *burst.Rx
	calls, n, refused int
}

func (r *countingReceiver) RecvDescs(out []packetio.Desc, scratch []uint64) (n, refused int, b uint64, tooMany bool) {
	n, refused, b, tooMany = r.c.RecvDescs(out, scratch)
	r.calls, r.n, r.refused = r.calls+1, r.n+n, r.refused+refused
	return n, refused, b, tooMany
}

// wild makes the frame's mbuf a received one, most of the time a good one, and
// returns the address the driver delivers for it.
func (r *rig) wild(rnd *rand.Rand, frame int) uint64 {
	m := r.l.MbufOffset(frame)
	room := r.l.BufferLen()
	off := rnd.Intn(room)
	length := 1 + rnd.Intn(room-off)
	if rnd.Intn(4) == 0 {
		length = room - off // to the last byte
	}
	switch rnd.Intn(32) {
	case 0:
		length = room - off + 1
	case 1:
		length = 0
	case 2:
		length = 0xffff
	case 3:
		off = rnd.Intn(1 << 16) // perhaps in another frame altogether
	case 4: // certainly in another's buffer, unless this is the last
		off, length = r.l.Stride+rnd.Intn(room), 1
	case 5: // just behind the buffer
		off, length = room, 1
	}
	mbuf.PrepareTx(r.region, m, poolA, uint16(off), uint32(length))
	flags := rnd.Uint64()
	if rnd.Intn(80) > 0 {
		flags &^= mbuf.Elsewhere
	}
	mbuf.SetOlFlags(r.region, m, flags)
	// What nobody here reads is anything at all: a check of one of these, made
	// on one side only, has to show.
	off16 := mbuf.Offsets()
	rnd.Read(r.region[m+off16["port"]:][:2])
	rnd.Read(r.region[m+off16["pkt_len"]-4:][:8]) // packet_type and pkt_len
	rnd.Read(r.region[m+off16["vlan_tci"]:][:12]) // and the hash and the outer VLAN tag
	va := r.regionVA + uint64(m)
	at := r.regionVA + uint64(r.l.BufferOffset(frame))
	mbuf.SetBuffer(r.region, m, at, at, uint16(r.l.BufferLen()))
	switch rnd.Intn(80) {
	case 5: // another buffer, and no flag that says so
		mbuf.SetBuffer(r.region, m, at+1<<rnd.Intn(63), at, uint16(r.l.BufferLen()))
	case 0:
		mbuf.SetNbSegs(r.region, m, uint16(rnd.Intn(4)))
	case 6: // one segment, and another behind it
		mbuf.SetNext(r.region, m, va)
	case 1:
		return r.regionVA - 1 - uint64(rnd.Intn(5000))
	case 2:
		return r.regionVA + uint64(len(r.region)) + uint64(rnd.Intn(5000))
	case 3:
		return uint64(rnd.Intn(5000)) // reading there is a crash
	case 4:
		return va + 1 + uint64(rnd.Intn(r.l.Stride-1)) // inside the frame, or the next one, and no mbuf
	}
	return va
}

// listPMD delivers a list of mbufs once.
type listPMD struct {
	oneShotPMD
	vas []uint64
}

func (p *listPMD) RxBurst(out []uint64) int {
	n := copy(out, p.vas)
	p.vas = nil
	return n
}

func TestReceiveInCDoesNotBelieveALyingDriver(t *testing.T) {
	r := newRigC(t, 8)
	rx := burst.NewRx(fakeport.Port(), 0, r.regionVA, 0, len(r.region), r.l)
	fakeport.Give(nil)
	fakeport.Lie(true)
	defer fakeport.Lie(false)
	if n, refused, b, tooMany := rx.RecvDescs(make([]packetio.Desc, 4), make([]uint64, 4)); n != 0 || refused != 0 || b != 0 || !tooMany {
		t.Errorf("%d packets, %d refused, %d bytes, too many: %v; want none, and that", n, refused, b, tooMany)
	}
}

func (goBurst) RxBurst(out []uint64) int { return fakeport.RxBurst(out) }

func BenchmarkReceive(b *testing.B) {
	const frames = 1024
	for _, n := range []int{1, 4, 8, 32, 64, 256} {
		for _, inC := range []bool{false, true} {
			name := map[bool]string{false: "Go", true: "C"}[inC]
			b.Run(fmt.Sprintf("batch=%d/%s", n, name), func(b *testing.B) {
				r := newRigC(b, frames)
				r.receiver = nil
				if inC {
					r.receiver = func(r *rig) DescReceiver {
						return burst.NewRx(fakeport.Port(), 0, r.regionVA, 0, len(r.region), r.l)
					}
				}
				q := r.rx(b, poolA, 0, frames, frames)
				q.cfg.PMD = goBurst{r.pmd}
				vas := make([]uint64, 2*frames)
				for i := range vas {
					m := r.l.MbufOffset(i % frames * r.l.Stride)
					mbuf.PrepareTx(r.region, m, poolA, uint16(r.l.Headroom), 60)
					vas[i] = r.regionVA + uint64(m)
				}
				at := 0
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					q.outstanding.Store(frames)
					fakeport.Give(vas[at : at+n])
					at = (at + n) % frames
					if len(q.Receive(n)) != n {
						b.Fatal("short")
					}
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/pkt")
			})
		}
	}
}

// A burst is counted in sixteen bits. No queue asks for more, and if one did the
// driver would get the front of the batch and not whatever is left of the count.
func TestSendInCNeverOffersMoreThanABurstCanCount(t *testing.T) {
	r := newRigC(t, 4)
	tx := burst.NewTx(fakeport.Port(), 0, r.regionVA, len(r.region), r.l, poolA)
	const n = 1<<16 + 7
	descs := make([]packetio.Desc, n)
	for i := range descs {
		descs[i] = packetio.Desc{Addr: uint64(r.l.DataStart()), Len: 60}
	}
	fakeport.Accept(1 << 16)
	valid, sent, bytes, _ := tx.SendDescs(descs, make([]uint64, n), 0)
	offered, _ := fakeport.Took()
	if valid != 1<<16-1 || sent != valid || bytes != uint64(sent)*60 || len(offered) != valid {
		t.Errorf("valid %d, sent %d, %d bytes, offered %d", valid, sent, bytes, len(offered))
	}
}

// The first address behind the region is foreign, though a good mbuf is there.
func TestReceiveInCEndsWithTheRegion(t *testing.T) {
	r := newRigC(t, 4)
	for frame := 2; frame < 4; frame++ {
		mbuf.PrepareTx(r.region, r.l.MbufOffset(frame*r.l.Stride), poolA, 0, 60)
	}
	end := r.l.MbufOffset(3 * r.l.Stride) // the region stops where this mbuf starts
	rx := burst.NewRx(fakeport.Port(), 0, r.regionVA, 0, end, r.l)
	last, behind := r.regionVA+uint64(r.l.MbufOffset(2*r.l.Stride)), r.regionVA+uint64(end)
	fakeport.Give([]uint64{last, behind})
	out, scratch := make([]packetio.Desc, 4), make([]uint64, 4)
	if n, refused, _, _ := rx.RecvDescs(out, scratch); n != 1 || refused != 1 || scratch[0] != behind {
		t.Errorf("%d described and %d refused, want the last inside described and the one behind refused", n, refused)
	}
}

// The C half finds the frame an address is in by itself, at every distance and
// up to the end of the largest region.
func TestFrameOfInC(t *testing.T) {
	const frames = 1 << 21
	for size := 512; size <= 1<<16; size *= 2 {
		for _, stride := range []int{size, size + 64, size + 128} {
			if f := burst.FrameOfDiffers(stride, pool.Reciprocal(stride), frames); f != frames {
				t.Errorf("%d apart: wrong in frame %d", stride, f)
			}
		}
	}
}

// A driver that delivers more buffers than it was given must not have them written
// over those that wait in the supply. The queue has failed then.
func TestReceiveIntoWithAFullSupply(t *testing.T) {
	r := newRigC(t, 12)
	supply := make([]uint64, 8)
	at := count.Index{Head: 1<<32 - 3, Tail: 2}
	for i := range supply {
		supply[i] = uint64(i) // 5, 6, 7, 0 and 1 are in use
	}
	rx := burst.NewRxInto(fakeport.Port(), 0, r.regionVA, len(r.region), r.l, supply, &at, new(count.Index))
	vas := make([]uint64, 6)
	for i := range vas {
		m := r.l.MbufOffset(i * r.l.Stride)
		mbuf.PrepareTx(r.region, m, poolA, 0, 60)
		vas[i] = r.regionVA + uint64(m)
	}
	mem, into := make([]byte, 600), make([]packetio.Desc, 6)
	for i := range into {
		into[i] = packetio.Desc{Addr: uint64(i * 100), Len: 100}
	}
	was := slices.Clone(supply)
	fakeport.Give(vas[:4])
	if got := rx.CopyBurst(mem, into, make([]uint64, 6), 12); got != (count.Into{Excess: true}) {
		t.Errorf("one more than there is room for: %+v", got)
	}
	if !slices.Equal(supply, was) || at != (count.Index{Head: 1<<32 - 3, Tail: 2}) {
		t.Errorf("the supply is %#x, %+v", supply, at)
	}
	fakeport.Give(vas[:3])
	if got, want := rx.CopyBurst(mem, into, make([]uint64, 6), 12), (count.Into{Got: 3, Seen: 3, N: 3, Bytes: 180}); got != want {
		t.Errorf("%+v, want %+v", got, want)
	}
	if want := []uint64{0, 1, vas[0], vas[1], vas[2], 5, 6, 7}; !slices.Equal(supply, want) || at.Tail != 5 {
		t.Errorf("the supply is %#x, %+v, want %#x", supply, at, want)
	}
	fakeport.Lie(true)
	defer fakeport.Lie(false)
	if got := rx.CopyBurst(mem, into, make([]uint64, 6), 12); got != (count.Into{TooMany: true}) {
		t.Errorf("a driver that lies: %+v", got)
	}
}

// In a batch that takes several calls, what went before the call with the impossible count
// is known. And if the refused packets are not all of this batch, nothing is.
func TestWhatIsKnownAfterAFault(t *testing.T) {
	for _, c := range []struct {
		name  string
		most  int
		burst func(call int, mbufs []uint64) int
		known int
	}{
		{"third call", 5, func(call int, mbufs []uint64) int {
			if call == 2 {
				return len(mbufs) + 1
			}
			return len(mbufs)
		}, 10},
		{"rearranged in the second call", 12, func(call int, mbufs []uint64) int {
			if call == 1 {
				mbufs[0], mbufs[3] = mbufs[3], mbufs[0]
				return 1
			}
			return len(mbufs)
		}, 12},
		{"a packet in two places", 16, func(_ int, mbufs []uint64) int {
			mbufs[15] = mbufs[14]
			return 14
		}, 0},
		{"another address", 16, func(_ int, mbufs []uint64) int {
			mbufs[15] += 64
			return 14
		}, 0},
	} {
		for name, send := range numbered {
			t.Run(c.name+"/"+name, func(t *testing.T) {
				r := newRigC(t, 64)
				q := r.tx(t, poolA, 0, 64, 64)
				q.cfg.Sender.(*fakeSender).c.Most(c.most)
				q.cfg.Most = c.most
				calls := 0
				r.pmd.adverse = func(mbufs []uint64) int {
					calls++
					return c.burst(calls-1, mbufs)
				}
				n, err := send(r, q, make([]uint64, 16))
				failed(t, r, q, 0, n, c.known, err, "the driver")
			})
		}
	}
}

// The supply has more places than the queue has buffers. More than are out cannot go into
// it all the same, whatever room there is.
func TestReceiveIntoKeepsToWhatIsOut(t *testing.T) {
	for _, more := range []int{0, 1, 4} {
		r := newRigC(t, 24)
		q := r.rxSupply(t, poolA, 0, 24, 32, 32)
		buf, at := q.cfg.Supply.Raw()
		_, returned := q.cfg.Returned.Raw()
		q.cfg.Into = burst.NewRxInto(fakeport.Port(), 0, r.regionVA, len(r.region), r.l, buf, at, returned)
		q.Fill(12) // and 12 stay free, as if the caller had them
		r.pmd.bulk = 1
		var vas []uint64
		for range 4 {
			va, _ := r.pmd.take()
			vas = append(vas, va)
		}
		for i := range more {
			vas = append(vas, r.regionVA+uint64(r.l.MbufOffset(int(q.pool.Top(12)[i]))))
		}
		for _, va := range vas {
			mbuf.PrepareTx(r.region, int(va-r.regionVA), poolA, mbuf.Headroom, 60)
		}
		mem, into := make([]byte, 64*16), make([]packetio.Desc, 16)
		for i := range into {
			into[i] = packetio.Desc{Addr: uint64(64 * i), Len: 64}
		}
		fakeport.Give(vas)
		held := q.pool.Pop(12, nil) // so that ReceiveInto does not post them
		n, _, err := q.ReceiveInto(mem, into)
		want, left := len(vas), 12
		if more > 0 { // the first of them may be the caller's
			want, left = 0, 8
		}
		if n != want || (err != nil) != (more > 0) || q.cfg.Supply.Len() != left || q.NumOutstanding() != 12 || len(held) != 12 {
			t.Errorf("%d more: %d packets, %v, %d in the supply, %d out", more, n, err, q.cfg.Supply.Len(), q.NumOutstanding())
		}
	}
}

// lateLoss is a driver whose frees do not fit after TransmitFrom has looked at the ring, and
// before C takes frames out of it.
type lateLoss struct {
	Copier
	returned *Ring
}

func (l lateLoss) CopyFrames(mem []byte, from []packetio.Desc, reuse int, frames, scratch []uint64, c *count.Tx) (valid, sent int, fault count.Fault, ok bool) {
	lose(l.returned)
	return l.Copier.CopyFrames(mem, from, reuse, frames, scratch, c)
}

func TestOverflowJustBeforeCTakesFrames(t *testing.T) {
	r := newRigC(t, 64)
	q := r.tx(t, poolA, 0, 64, 32)
	var has []uint64
	r.pmd.adverse = func(m []uint64) int { has = append(has, m...); return len(m) }
	if n, err := q.TransmitFrom(make([]byte, 60), some(8)); n != 8 || err != nil {
		t.Fatal(n, err)
	}
	for _, va := range has {
		r.pmd.free(va)
	}
	r.pmd.adverse = func([]uint64) int { t.Error("the driver was called"); return 0 }
	q.cfg.Copier = lateLoss{q.cfg.Copier, q.cfg.Returned}
	n, err := q.TransmitFrom(make([]byte, 60), some(4)) // the other four go home before
	if n != 0 || !errors.Is(err, errOverflow) || q.cfg.Returned.Len() != 4 || q.NumInFlight() != 4 {
		t.Errorf("%d, %v, %d in the ring and %d in flight", n, err, q.cfg.Returned.Len(), q.NumInFlight())
	}
	census(t, r, q, nil, nil)
}
