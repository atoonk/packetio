package queue

import (
	"bytes"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"math/rand"
	"testing"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk/internal/mbuf"
)

// Every frame has exactly one owner at every moment: a free list, the supply,
// the driver, a returned ring, or the caller. A frame with two owners is two
// packets in one buffer, and one with none is lost for good. Neither shows in
// a counter, so this test looks for the frames themselves.
//
// It drives a receive queue and two transmit queues with random calls against
// a driver that misbehaves in every way a real one may: it takes part of a
// burst or none of it, keeps what it sent, chains packets, and hands frames
// back late. Its chains are well formed; TestAChainThatDoesNotAddUp has the ones
// that are not. The calls come one after another, as a queue's owner makes them,
// so this says nothing about calls that race. One transmit queue sends frames of its own (Complete), the other
// forwards received ones (Reclaim). After every call all frames are counted.
// TestMixedUseKeepsEveryFrame does both on one queue.

var (
	ownershipSeeds = flag.Int("ownership.seeds", 40, "random runs of TestEveryFrameHasOneOwner")
	ownershipSeed  = flag.Int64("ownership.seed", 0, "run this seed only")
)

// rigs are the ways to build a queue: all of it in Go, and, in a build with DPDK,
// receiving and ordinary sending in C.
var rigs = map[string]func(t testing.TB, frames int) *rig{"Go": newRig}

func TestEveryFrameHasOneOwner(t *testing.T) {
	for name, build := range rigs {
		t.Run(name, func(t *testing.T) { testOwnership(t, build) })
	}
}

func testOwnership(t *testing.T, build func(testing.TB, int) *rig) {
	if *ownershipSeed != 0 {
		runOwnership(t, *ownershipSeed, build)
		return
	}
	var total tally
	for seed := int64(1); seed <= int64(*ownershipSeeds); seed++ {
		if !t.Run(fmt.Sprint(seed), func(t *testing.T) { total.add(runOwnership(t, seed, build)) }) {
			t.Fatalf("run again with -ownership.seed=%d", seed)
		}
	}
	// The runs must have been where the bugs would be.
	if total.received == 0 || total.forwarded == 0 || total.sent == 0 || total.partial == 0 ||
		total.refused == 0 || total.chained == 0 || total.dry == 0 || total.reclaimed == 0 ||
		total.unused == 0 {
		t.Errorf("the runs did not reach every case: %+v", total)
	}
}

// tally is how often a run reached what it is for.
type tally struct {
	received, forwarded, sent, reclaimed int
	partial, refused, chained, dry       int
	unused                               int // buffers the driver gave back empty
}

func (a *tally) add(b tally) {
	a.received += b.received
	a.forwarded += b.forwarded
	a.sent += b.sent
	a.reclaimed += b.reclaimed
	a.partial += b.partial
	a.refused += b.refused
	a.chained += b.chained
	a.dry += b.dry
	a.unused += b.unused
}

// held is a frame the caller owns and the packet it left there, which nothing
// may touch until the caller gives the frame up.
type held struct {
	d    packetio.Desc
	want []byte
}

type world struct {
	t        *testing.T
	rnd      *rand.Rand
	r        *rig
	rx       *Rx
	own, fwd *Tx
	frames   int

	got       []held // received
	built     []held // allocated from own
	reclaimed []packetio.Desc

	seq, next uint64 // packets delivered, and the next one Receive must return
	n         tally
	op        string
}

func runOwnership(t *testing.T, seed int64, build func(testing.TB, int) *rig) tally {
	rnd := rand.New(rand.NewSource(seed))
	pick := func(v ...int) int { return v[rnd.Intn(len(v))] }
	const poolC = 0xcccc0000
	rxFrames, ownFrames, fwdFrames := pick(24, 64, 200), pick(8, 64, 130), pick(1, 16)
	w := &world{t: t, rnd: rnd, frames: rxFrames + ownFrames + fwdFrames}
	w.r = build(t, w.frames)
	depth := pick(8, 32, 128)
	w.rx = w.r.rxSupply(t, poolA, 0, rxFrames, depth, pick(16, 64, 1024))
	w.own = w.r.tx(t, poolB, rxFrames, ownFrames, depth)
	w.fwd = w.r.tx(t, poolC, rxFrames+ownFrames, fwdFrames, depth)
	w.r.pmd.watch = true
	w.r.pmd.bulk = pick(1, 4, 8)
	w.census()

	ops := []struct {
		name string
		do   func()
	}{
		{"Fill", w.fill}, {"Fill", w.fill}, {"deliver", w.deliver}, {"deliver", w.deliver},
		{"Receive", w.receive}, {"Receive", w.receive}, {"Recycle", w.recycle},
		{"forward", w.forward}, {"forward", w.forward}, {"Reclaim", w.reclaim}, {"Reclaim", w.reclaim},
		{"Alloc", w.alloc}, {"Transmit", w.transmit}, {"Free", w.free}, {"Complete", w.complete},
		{"bad descriptor", w.badDescriptor}, {"DrainReturned", func() { w.rx.DrainReturned() }},
		{"driver", func() {
			w.r.pmd.accept = pick(0, 0, 1, 3, 17)
			w.r.pmd.refuse = rnd.Intn(8) == 0
			w.r.pmd.compThresh = pick(0, 1, 8, 32)
			w.r.pmd.chainEvery = pick(0, 0, 0, 5)
			if rnd.Intn(4) == 0 {
				w.n.unused += w.r.pmd.unuse()
			}
		}},
	}
	steps := 400 + rnd.Intn(1200)
	for i := 0; i < steps && !t.Failed(); i++ {
		o := ops[rnd.Intn(len(ops))]
		w.op = fmt.Sprintf("step %d, %s", i, o.name)
		o.do()
		w.census()
	}
	if t.Failed() {
		return w.n
	}
	w.closeAndCheck()
	w.n.dry = w.r.pmd.noBuf
	return w.n
}

func (w *world) fill() { w.rx.Fill(w.rnd.Intn(w.rx.NumFreeFillSlots() + 3)) }

func (w *world) deliver() {
	for i := w.rnd.Intn(40); i > 0; i-- {
		pkt := make([]byte, 60+w.rnd.Intn(200))
		w.rnd.Read(pkt)
		binary.LittleEndian.PutUint64(pkt, w.seq)
		w.seq++
		w.r.pmd.deliver(pkt)
	}
}

func (w *world) receive() {
	sent := len(w.r.pmd.chainedSeqs)
	for _, d := range w.rx.Receive(w.rnd.Intn(70)) {
		p := w.r.region[d.Addr : d.Addr+uint64(d.Len)]
		for w.isChained(w.next) {
			w.next++
		}
		if seq := binary.LittleEndian.Uint64(p); seq != w.next {
			w.t.Fatalf("%s: packet %d arrived where %d was due", w.op, seq, w.next)
		}
		w.next++
		w.got = append(w.got, held{d, bytes.Clone(p)})
		w.n.received++
	}
	w.n.chained += len(w.r.pmd.chainedSeqs) - sent
}

func (w *world) isChained(seq uint64) bool { return w.r.pmd.chainedSeqs[seq] }

// take removes a random run from the front or the middle of a list.
func take[T any](rnd *rand.Rand, list *[]T) []T {
	if len(*list) == 0 {
		return nil
	}
	i := rnd.Intn(len(*list))
	j := i + 1 + rnd.Intn(len(*list)-i)
	out := append([]T(nil), (*list)[i:j]...)
	*list = append((*list)[:i:i], (*list)[j:]...)
	return out
}

func (w *world) check(hs []held) []packetio.Desc {
	var ds []packetio.Desc
	for _, h := range hs {
		if !bytes.Equal(w.r.region[h.d.Addr:h.d.Addr+uint64(len(h.want))], h.want) {
			w.t.Fatalf("%s: a packet changed while the caller owned its frame", w.op)
		}
		ds = append(ds, h.d)
	}
	return ds
}

func (w *world) recycle() {
	w.rx.Recycle(w.check(take(w.rnd, &w.got)))
	w.rx.Recycle(take(w.rnd, &w.reclaimed))
}

func (w *world) forward() {
	hs := take(w.rnd, &w.got)
	n := w.send(w.fwd, w.check(hs))
	w.n.forwarded += n
	w.got = append(w.got, hs[n:]...) // the rest is still the caller's
}

func (w *world) send(q *Tx, ds []packetio.Desc) int {
	var n int
	if w.rnd.Intn(3) == 0 {
		var err error
		if n, err = q.TransmitOffload(ds, make([]packetio.Offload, len(ds))); err != nil {
			w.t.Fatalf("%s: %v", w.op, err)
		}
	} else {
		n = q.Transmit(ds)
	}
	if n < 0 || n > len(ds) {
		w.t.Fatalf("%s: took %d of %d", w.op, n, len(ds))
	}
	if n > 0 && n < len(ds) {
		w.n.partial++
	}
	return n
}

func (w *world) reclaim() {
	before := len(w.reclaimed)
	w.reclaimed, _ = w.fwd.Reclaim(w.rnd.Intn(40), w.reclaimed)
	w.n.reclaimed += len(w.reclaimed) - before
}

func (w *world) alloc() {
	for _, d := range w.own.Alloc(w.rnd.Intn(40)) {
		pkt := make([]byte, 60+w.rnd.Intn(200))
		w.rnd.Read(pkt)
		d.Len = uint32(copy(w.r.region[d.Addr:], pkt))
		w.built = append(w.built, held{d, pkt})
	}
}

func (w *world) transmit() {
	hs := take(w.rnd, &w.built)
	n := w.send(w.own, w.check(hs))
	w.n.sent += n
	w.built = append(w.built, hs[n:]...)
}

func (w *world) free()     { w.own.Free(w.check(take(w.rnd, &w.built))) }
func (w *world) complete() { w.own.Complete(w.rnd.Intn(40)) }

// badDescriptor sends a batch with a descriptor in it that names no packet.
// The packets before it may go, and nothing from it on.
func (w *world) badDescriptor() {
	hs := take(w.rnd, &w.built)
	if len(hs) == 0 {
		return
	}
	ds := w.check(hs)
	bad := w.rnd.Intn(len(ds))
	was := ds[bad]
	switch w.rnd.Intn(5) {
	case 0:
		ds[bad].Len = 0
	case 1:
		ds[bad].Len = uint32(w.r.l.FrameSize)
	case 2:
		ds[bad].Addr = uint64(len(w.r.region)) + 512
	case 3:
		ds[bad].Addr = w.r.frameOf(ds[bad].Addr) // the object header
	case 4: // from the last byte of the buffer to behind it
		ds[bad].Addr = w.r.frameOf(ds[bad].Addr) + uint64(w.r.l.FrameSize) - 1
		ds[bad].Len = 2
	}
	n := w.own.Transmit(ds)
	if n > bad {
		w.t.Fatalf("%s: took %d descriptors, and number %d (%+v) names no packet", w.op, n, bad, ds[bad])
	}
	ds[bad] = was
	w.n.refused++
	w.n.sent += n
	w.built = append(w.built, hs[n:]...)
}

// census finds every frame and fails unless each is in exactly one place.
func (w *world) census() {
	w.t.Helper()
	where := make([]string, w.frames)
	put := func(place string, off uint64) {
		f := off / uint64(w.r.l.Stride)
		if f >= uint64(w.frames) {
			w.t.Fatalf("%s: %s holds offset %#x, which is no frame", w.op, place, off)
		}
		if where[f] != "" {
			w.t.Fatalf("%s: frame %d is in two places: %s and %s", w.op, f, where[f], place)
		}
		where[f] = place
	}
	vas := func(place string, list []uint64) {
		for _, va := range list {
			put(place, va-w.r.regionVA)
		}
	}
	descs := func(place string, list []packetio.Desc) {
		for _, d := range list {
			put(place, d.Addr)
		}
	}
	for _, q := range []struct {
		name string
		b    *base
	}{{"rx", &w.rx.base}, {"own", &w.own.base}, {"fwd", &w.fwd.base}} {
		// Out and back in the same order, which leaves the pool as it was.
		free := q.b.pool.Pop(q.b.pool.Len(), nil)
		for _, f := range free {
			put(q.name+"'s free list", f)
			q.b.pool.Push(f)
		}
		vas(q.name+"'s returned ring", q.b.cfg.Returned.peek())
		if err := q.b.Dead(); err != nil {
			w.t.Fatalf("%s: %s: %v", w.op, q.name, err)
		}
		if n := q.b.PoolRejected(); n != 0 {
			w.t.Fatalf("%s: %s's pool refused %d frames", w.op, q.name, n)
		}
	}
	supply := w.rx.supplyOffsets()
	for _, off := range supply {
		put("the supply", off)
	}
	vas("the driver's receive side", w.r.pmd.held)
	vas("the driver's transmit side", w.r.pmd.holding)
	descs("the caller's reclaimed frames", w.reclaimed)
	for _, l := range [][]held{w.got, w.built} {
		for _, h := range l {
			put("the caller", h.d.Addr)
		}
	}
	for f, place := range where {
		if place == "" {
			w.t.Fatalf("%s: frame %d is nowhere", w.op, f)
		}
	}
	if err := w.r.pmd.fault; err != nil {
		w.t.Fatalf("%s: %v", w.op, err)
	}

	// The counts the queues report are counts of these same frames.
	if got, want := w.rx.NumOutstanding(), len(supply)+len(w.r.pmd.held)+w.rx.cfg.Returned.Len(); got != want {
		w.t.Fatalf("%s: NumOutstanding %d, and the driver has %d", w.op, got, want)
	}
	inFlight := w.own.NumInFlight() + w.fwd.NumInFlight()
	if want := len(w.r.pmd.holding) + w.own.cfg.Returned.Len() + w.fwd.cfg.Returned.Len(); inFlight != want {
		w.t.Fatalf("%s: %d in flight, and the driver has %d", w.op, inFlight, want)
	}
	if got := w.rx.Stats.Packets.Load(); got != uint64(w.n.received) {
		w.t.Fatalf("%s: %d packets counted, %d received", w.op, got, w.n.received)
	}
	if got := w.own.Stats.Packets.Load() + w.fwd.Stats.Packets.Load(); got != uint64(w.n.sent+w.n.forwarded) {
		w.t.Fatalf("%s: %d packets counted, %d sent", w.op, got, w.n.sent+w.n.forwarded)
	}
}

// closeAndCheck closes the queues and then stops the driver, which hands back
// everything it still has. A closed queue takes and gives nothing.
func (w *world) closeAndCheck() {
	w.op = "after Close"
	w.rx.Close()
	w.own.Close()
	w.fwd.Close()
	w.deliver()
	_, reclaimed := w.fwd.Reclaim(8, nil)
	if n := w.rx.Fill(8) + len(w.rx.Receive(8)) + len(w.own.Alloc(8)) + w.own.Complete(8) +
		reclaimed + w.fwd.Transmit(w.check(w.got)); n != 0 {
		w.t.Fatalf("closed queues still moved %d frames", n)
	}
	if _, err := w.own.TransmitOffload(nil, nil); !errors.Is(err, packetio.ErrClosed) {
		w.t.Fatalf("TransmitOffload on a closed queue: %v", err)
	}
	w.census()
	w.r.pmd.stop()
	w.census()
}

// peek lists what a ring holds and leaves it there.
func (r *Ring) peek() []uint64 {
	var out []uint64
	for i := *r.head; i != *r.tail; i++ {
		out = append(out, r.buf[i&r.mask])
	}
	return out
}

// supplyOffsets is where in the region the frames in the supply are.
func (q *Rx) supplyOffsets() []uint64 {
	out := q.cfg.Supply.peek()
	for i := range out {
		out[i] -= q.cfg.RegionVA
	}
	return out
}

// checkMbuf is what the driver may assume of a buffer it takes from a pool,
// and what DPDK's rte_mbuf_raw_alloc promises it.
func checkMbuf(region []byte, m int, pool uint64) error {
	if mbuf.NbSegs(region, m) != 1 || mbuf.Refcnt(region, m) != 1 || mbuf.Next(region, m) != 0 {
		return fmt.Errorf("the driver got an mbuf with %d segments, %d references and next %#x",
			mbuf.NbSegs(region, m), mbuf.Refcnt(region, m), mbuf.Next(region, m))
	}
	if p := mbuf.Pool(region, m); p != pool {
		return fmt.Errorf("the driver got an mbuf of pool %#x from pool %#x", p, pool)
	}
	return nil
}
