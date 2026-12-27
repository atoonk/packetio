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
)

// A program may receive on several queues, forward from any of them on any
// transmit queue, and send packets of its own there too, allocated or through
// SendFunc or TransmitFrom. This does all of that at random with drivers that take part of a
// burst and hand frames back late, and also from inside the callback of SendFunc.
//
// Every frame has an origin, the queue whose part of the region it is in, which
// never changes, and one owner at a time. The test keeps its own book of what
// the caller has and how each frame was sent, and after every call looks where
// each frame really is.
func TestMixedUseKeepsEveryFrame(t *testing.T) {
	for name, build := range rigs {
		t.Run(name, func(t *testing.T) { testMixed(t, build) })
	}
}

func testMixed(t *testing.T, build func(testing.TB, int) *rig) {
	var total mixedTally
	for seed := int64(1); seed <= int64(*ownershipSeeds); seed++ {
		if *ownershipSeed != 0 {
			seed = *ownershipSeed
		}
		for _, rings := range []int{1, 4} {
			if !t.Run(fmt.Sprintf("%d/%d", rings, seed), func(t *testing.T) { runMixed(t, seed, rings, &total, build) }) {
				t.Fatalf("run again with -ownership.seed=%d", seed)
			}
		}
		if *ownershipSeed != 0 {
			return
		}
	}
	for what, n := range map[string]int{
		"frames forwarded": total.forwarded, "frames sent by SendFunc": total.generated,
		"allocated frames sent": total.allocated, "short sends": total.short,
		"frames held": total.held, "sends with only held frames in the way": total.pressed,
		"SendFunc frames Reclaim kept": total.kept, "frames that went out by another ring": total.crossed,
		"frames that waited": total.waited, "frames copied by TransmitFrom": total.copied,
		"packets copied out of another queue's frames": total.borrowed, "bad entries": total.bad, "bad entries behind a short send": total.badLater,
		"calls inside a callback": total.nested, "copies sent inside a callback": total.copiedInside, "full rings": total.asked, "copies by a queue that never transmitted": total.private, "frames beyond the depth": total.extra,
	} {
		if n == 0 {
			t.Errorf("the runs reached no %s", what)
		}
	}
}

type mixedTally struct {
	forwarded, generated, allocated, short, held, pressed, kept, crossed, waited, asked, extra int
	copied, borrowed, bad, badLater, nested, copiedInside, private                             int
}

// How a frame that is out was sent.
const (
	notSent = iota
	byTransmit
	bySendFunc // or TransmitFrom: in either case the caller never had it
)

// lent is a slice a queue returned, which stays as it is until the same call
// reuses it, and a copy of it.
type lent struct{ slice, was []packetio.Desc }

type mixedWorld struct {
	t       *testing.T
	rnd     *rand.Rand
	l       int // frame size
	region  []byte
	va      uint64
	rx      []*Rx
	rxPMD   []*fakePMD
	tx      []*logical
	origin  []*base
	sent    []int // by frame
	caller  map[uint64]packetio.Desc
	waited  []int // by frame: calls of Reclaim since it was finished
	lent    map[any]lent
	private *logical // nothing goes through Transmit here
	pressed bool     // ask Reclaim for little, and often
	op      string
	n       *mixedTally

	mem      []byte         // the caller's own
	building []map[int]bool // frames that the SendFunc calls we are inside of have out
}

// logical is dpdk.TxQueue: rings used in turn. Its calls are written the same way.
type logical struct {
	qs   []*Tx
	pmds []*fakePMD
	next int

	reclaimAt int

	packets, bytes map[*Tx]uint64 // that the driver took, by the book
}

func (q *logical) took(t *Tx, packets, bytes int) {
	q.packets[t] += uint64(packets)
	q.bytes[t] += uint64(bytes)
}

func (q *logical) turn() *Tx {
	t := q.qs[q.next]
	q.next = (q.next + 1) % len(q.qs)
	return t
}

func runMixed(t *testing.T, seed int64, rings int, n *mixedTally, build func(testing.TB, int) *rig) {
	rnd := rand.New(rand.NewSource(seed))
	pick := func(v ...int) int { return v[rnd.Intn(len(v))] }
	const rxFrames = 96
	txFrames, depth := pick(8, 40), pick(8, 32)
	r := build(t, 2*rxFrames+2*rings*txFrames)
	w := newMixedWorld(t, rnd, r, rings, rxFrames, txFrames, depth, n, func() (ring txRing) {
		if kind := rnd.Intn(4); kind > 0 {
			ring = txRing{depth, freeing(kind - 1)}
		}
		return ring
	})
	w.pressed = seed%2 == 0
	if seed%3 != 0 {
		w.private = w.tx[0]
	}

	ops := []struct {
		name string
		do   func(*logical)
	}{
		{"receive", w.receive}, {"receive", w.receive}, {"forward", w.send}, {"forward", w.send},
		{"SendFunc", w.sendFunc}, {"SendFunc", w.sendFunc},
		{"TransmitFrom", w.transmitFrom}, {"TransmitFrom", w.transmitFrom}, {"Alloc", w.alloc}, {"Complete", w.complete},
		{"Reclaim", w.reclaim}, {"give back", w.giveBack},
		{"driver", func(q *logical) {
			p := q.pmds[rnd.Intn(rings)]
			p.finish(rnd.Intn(2 * depth))
			p.accept, p.compThresh, p.refuse = pick(0, 0, 1, 5), pick(0, 0, 1, 8, 32), rnd.Intn(8) == 0
		}},
	}
	for i := 0; i < 600; i++ {
		if i == 400 && seed%3 == 1 {
			w.private = nil // from here on it does
		}
		o := ops[rnd.Intn(len(ops))]
		w.op = fmt.Sprintf("step %d, %s", i, o.name)
		o.do(w.tx[rnd.Intn(2)])
		w.look()
		if w.pressed {
			w.op += " and Reclaim"
			w.reclaim(w.tx[i%2])
			w.look()
		}
	}

	// Everything goes home when the drivers finish and the caller tidies up.
	w.op = "at the end"
	for _, q := range w.tx {
		for _, p := range q.pmds {
			p.release()
		}
		for i := 0; i < 1000 && q.inFlight() > 0; i++ {
			w.reclaim(q)
			w.look()
		}
	}
	for a, d := range w.caller {
		delete(w.caller, a)
		w.home(d)
	}
	w.look()
	for _, q := range w.tx {
		for i, r := range q.qs {
			if r.NumFreeFrames() != txFrames || r.NumInFlight() != 0 {
				t.Errorf("ring %d has %d of %d frames and %d in flight", i, r.NumFreeFrames(), txFrames, r.NumInFlight())
			}
		}
	}
}

// newMixedWorld is two receive queues and two transmit queues of some rings each,
// and a book in which every frame is at home.
func newMixedWorld(t *testing.T, rnd *rand.Rand, r *rig, rings, rxFrames, txFrames, depth int, n *mixedTally,
	ring func() txRing) *mixedWorld {
	w := &mixedWorld{t: t, rnd: rnd, l: r.l.Stride, region: r.region, va: r.regionVA,
		caller: map[uint64]packetio.Desc{}, lent: map[any]lent{}, n: n, mem: make([]byte, 1<<16)}
	rnd.Read(w.mem)
	at := 0
	own := func(b *base) {
		for i := 0; i < b.cfg.Frames; i++ {
			w.origin = append(w.origin, b)
		}
		at += b.cfg.Frames
	}
	driver := func() *fakePMD {
		r.pmd = newFakePMD(r.region, r.regionVA, r.l)
		r.pmd.watch = true
		return r.pmd
	}
	for i := 0; i < 2; i++ {
		w.rxPMD = append(w.rxPMD, driver())
		q := r.rx(t, poolA, at, rxFrames, 32)
		w.rx = append(w.rx, q)
		own(&q.base)
	}
	for i := 0; i < 2; i++ {
		l := &logical{packets: map[*Tx]uint64{}, bytes: map[*Tx]uint64{}}
		for j := 0; j < rings; j++ {
			p := driver()
			p.ring = ring()
			l.pmds = append(l.pmds, p)
			q := r.tx(t, poolB+uint64(at)<<16, at, txFrames, depth)
			l.qs = append(l.qs, q)
			own(&q.base)
		}
		Join(l.qs)
		w.tx = append(w.tx, l)
	}
	w.sent, w.waited = make([]int, len(w.origin)), make([]int, len(w.origin))
	w.look()
	return w
}

func (q *logical) inFlight() (n int) {
	for _, t := range q.qs {
		n += t.NumInFlight()
	}
	return n
}

func (w *mixedWorld) frame(d packetio.Desc) int { return int(d.Addr) / w.l }

// own puts frames in the caller's hands.
func (w *mixedWorld) own(ds []packetio.Desc) {
	for _, d := range ds {
		f := w.frame(d)
		if _, has := w.caller[uint64(f)]; has {
			w.t.Fatalf("%s: the caller was given frame %d, which it has", w.op, f)
		}
		w.caller[uint64(f)] = d
	}
}

func (w *mixedWorld) receive(*logical) {
	i := w.rnd.Intn(2)
	q := w.rx[i]
	q.Fill(q.NumFreeFillSlots())
	for n := w.rnd.Intn(24); n > 0; n-- {
		w.rxPMD[i].deliver(make([]byte, 60))
	}
	w.keep(q, q.Receive(w.rnd.Intn(24)))
}

// some takes some of what the caller has, whoever it is from.
func (w *mixedWorld) some() (ds []packetio.Desc) {
	for f := range w.origin { // in order, so that a seed repeats
		if d, has := w.caller[uint64(f)]; has && w.rnd.Intn(3) == 0 {
			ds = append(ds, d)
		}
	}
	w.rnd.Shuffle(len(ds), func(i, j int) { ds[i], ds[j] = ds[j], ds[i] })
	return ds
}

// send transmits what the caller has: received frames, allocated ones, or both.
// What is not taken stays the caller's, and may go to another ring next.
func (w *mixedWorld) send(q *logical) {
	if q == w.private {
		q = w.tx[1]
	}
	ds := w.some()
	for i := range ds {
		// An allocated frame may be sent by the queue it is from, a received one
		// by any.
		if b := w.origin[w.frame(ds[i])]; b != &w.rx[0].base && b != &w.rx[1].base && !q.has(b) {
			ds = ds[:i]
			break
		}
		// Bits no backend may take for its own.
		ds[i].Len, ds[i].Options = 60, w.rnd.Uint32()
	}
	r := q.turn()
	n := r.Transmit(ds)
	q.took(r, n, 60*n)
	if n < len(ds) {
		w.n.short++
		if r.Stats.InFlight.Load() == 0 && r.held.Len() == r.cfg.Depth {
			w.n.pressed++
		}
	}
	for _, d := range ds[:n] {
		f := w.frame(d)
		delete(w.caller, uint64(f))
		w.sent[f], w.waited[f] = byTransmit, 0
		switch b := w.origin[f]; {
		case !q.has(b):
			w.n.forwarded++
		case b != &r.base:
			w.n.crossed++
			fallthrough
		default:
			w.n.allocated++
		}
	}
}

func (q *logical) has(b *base) bool {
	for _, t := range q.qs {
		if b == &t.base {
			return true
		}
	}
	return false
}

// sendFunc has a builder that may stop early or fail.
func (w *mixedWorld) sendFunc(q *logical) {
	t := q.turn()
	count, end, last := 1+w.rnd.Intn(12), 0, 1<<20
	switch w.rnd.Intn(4) {
	case 0: // the builder fails
		last, end = w.rnd.Intn(count), 1<<20
	case 1: // or stops
		last = w.rnd.Intn(count)
	}
	var built []int
	failed := false
	depth := len(w.building)
	n, err := t.SendFunc(count, func(i int, b []byte) int {
		if i == 0 { // the frames this call has taken are in no place we can look at
			w.building = append(w.building, map[int]bool{})
			for _, f := range w.nowhere() {
				if w.origin[f] != &t.base {
					w.t.Fatalf("%s: SendFunc has frame %d of another ring", w.op, f)
				}
				w.building[depth][f] = true
			}
		}
		if f := int(uintptr(unsafe.Pointer(&b[0]))-uintptr(unsafe.Pointer(&w.region[0]))) / w.l; !w.building[depth][f] {
			w.t.Fatalf("%s: SendFunc has a packet built in frame %d, which is not out", w.op, f)
		}
		if depth < 3 && w.rnd.Intn(6) == 0 {
			w.inside(depth)
		}
		if i == last {
			failed = end > 0
			return end
		}
		built = append(built, int(uintptr(unsafe.Pointer(&b[0]))-uintptr(unsafe.Pointer(&w.region[0])))/w.l)
		return 60
	})
	w.building = w.building[:depth]
	q.took(t, n, 60*n)
	if (err != nil) != failed || n > len(built) || err != nil && n != 0 {
		w.t.Fatalf("%s: sent %d of %d packets, %v", w.op, n, len(built), err)
	}
	for _, f := range built[:n] {
		w.sent[f], w.waited[f] = bySendFunc, 0
		w.n.generated++
	}
}

// inside does something with either queue from a callback.
func (w *mixedWorld) inside(depth int) {
	op, q := w.op, w.tx[w.rnd.Intn(2)]
	ops := []func(*logical){w.transmitFrom, w.transmitFrom, w.sendFunc, w.send, w.alloc, w.complete, w.reclaim, w.giveBack}
	i := w.rnd.Intn(len(ops))
	w.op = fmt.Sprintf("%s, op %d inside it at depth %d", op, i, depth+1)
	copied := w.n.copied
	ops[i](q)
	w.look()
	w.op = op
	w.n.nested++
	w.n.copiedInside += w.n.copied - copied
}

// transmitFrom sends copies of the caller's own memory, or of packets in frames the
// caller has received and keeps.
func (w *mixedWorld) transmitFrom(q *logical) {
	t := q.turn()
	mem, borrowed := w.mem, w.rnd.Intn(3) == 0
	var from []packetio.Desc
	if borrowed {
		mem = w.region
		for _, d := range w.some() {
			d.Len, d.Options = 60, packetio.OptChecksumOK
			from = append(from, d)
		}
	} else {
		for range w.rnd.Intn(2*t.cfg.Depth + 2) {
			n := 1 + w.rnd.Intn(300)
			if w.rnd.Intn(20) == 0 {
				n = int(t.room())
			}
			from = append(from, packetio.Desc{Addr: uint64(w.rnd.Intn(len(mem) - n + 1)), Len: uint32(n), Options: w.rnd.Uint32() &^ packetio.OptContinued})
		}
	}
	bad, why := len(from), error(nil)
	if len(from) > 0 && w.rnd.Intn(3) == 0 {
		bad, why = w.rnd.Intn(len(from)), packetio.ErrBadLength
		switch d := &from[bad]; w.rnd.Intn(6) {
		case 0:
			d.Len = 0
		case 1:
			d.Len = uint32(t.room()) + 1
		case 2:
			d.Addr = uint64(len(mem))
		case 3:
			d.Addr = uint64(len(mem)) - uint64(d.Len) + 1
		case 4:
			*d = packetio.Desc{Addr: 1<<63 - 1, Len: 1<<32 - 1}
		case 5:
			d.Options |= packetio.OptContinued
			why = packetio.ErrUnsupported
		}
	}
	was, wasMem := slices.Clone(from), bytes.Clone(mem)
	if borrowed { // the driver writes nothing, and other frames do change
		wasMem = nil
	}
	var pmd *fakePMD
	for i := range q.qs {
		if q.qs[i] == t {
			pmd = q.pmds[i]
		}
	}
	n, err := t.TransmitFrom(mem, from)
	if n < 0 || n > bad || n == bad && !errors.Is(err, why) || n < bad && err != nil {
		w.t.Fatalf("%s: %d of %d packets, entry %d is a bad one: %v", w.op, n, len(from), bad, err)
	}
	if !slices.Equal(from, was) || wasMem != nil && !bytes.Equal(mem, wasMem) {
		w.t.Fatalf("%s: the caller's memory or entries have changed", w.op)
	}
	total := 0
	for i, d := range from[:n] {
		at := len(pmd.holding) - n + i
		if at < 0 || !bytes.Equal(pmd.sentBytes[at], mem[d.Addr:][:d.Len]) {
			w.t.Fatalf("%s: packet %d of %d is not what the driver got", w.op, i, n)
		}
		f := int(pmd.holding[at]-w.va) / w.l
		if w.origin[f] != &t.base {
			w.t.Fatalf("%s: a copy went out in frame %d, which is not this ring's", w.op, f)
		}
		w.sent[f], w.waited[f] = bySendFunc, 0
		total += int(d.Len)
	}
	q.took(t, n, total)
	w.n.copied += n
	if q == w.private {
		w.n.private += n
	}
	if borrowed {
		w.n.borrowed += n
	}
	if n == bad && err != nil {
		w.n.bad++
	} else if bad < len(from) {
		w.n.badLater++
	}
}

func (w *mixedWorld) alloc(q *logical) {
	r := q.qs[q.next]
	w.keep(r, r.Alloc(w.rnd.Intn(12)))
}

// keep puts frames in the caller's hands and holds on to the slice they came in.
func (w *mixedWorld) keep(by any, ds []packetio.Desc) {
	w.own(ds)
	w.lent[by] = lent{ds, slices.Clone(ds)}
}

func (w *mixedWorld) complete(q *logical) {
	for _, t := range q.qs {
		done := t.NumCompleted()
		before := t.NumHeld()
		if n := t.Complete(done); n != done || t.NumCompleted() != 0 {
			w.t.Fatalf("%s: Complete dealt with %d of %d and left %d", w.op, n, done, t.NumCompleted())
		}
		w.n.held += t.NumHeld() - before
	}
}

// reclaim is TxQueue.Reclaim, behind something the caller already had.
func (w *mixedWorld) reclaim(q *logical) {
	max := []int{0, 1, 2, 5, 1 << 20}[w.rnd.Intn(5)]
	if w.pressed {
		max = 1
	}
	waiting := w.finished(q)
	first := packetio.Desc{Addr: 1, Len: 2, Options: 3}
	out, work := []packetio.Desc{first}, 0
	at := q.reclaimAt
	for i := 0; i < len(q.qs) && work < max; i++ {
		t := q.qs[at]
		at = (at + 1) % len(q.qs)
		had, frames := t.NumInFlight(), len(out)
		var n int
		out, n = t.Reclaim(max-work, out)
		if n > max-work || had-t.NumInFlight() != n || len(out)-frames > n {
			w.t.Fatalf("%s: asked for %d, dealt with %d, gave %d, and %d fewer are in flight",
				w.op, max-work, n, len(out)-frames, had-t.NumInFlight())
		}
		w.n.kept += n - (len(out) - frames)
		work += n
	}
	if work >= max {
		q.reclaimAt = at
	}
	if out[0] != first {
		w.t.Fatalf("%s: overwrote what was in out", w.op)
	}
	w.wait(q, max, waiting)
	for _, d := range out[1:] {
		f := w.frame(d)
		if w.sent[f] != byTransmit {
			w.t.Fatalf("%s: gave the caller frame %d, which it did not send (%d)", w.op, f, w.sent[f])
		}
	}
	w.own(out[1:])
	// And what it kept for itself is only what the caller never had. look marks
	// free frames as not sent, so these got there just now.
	for _, l := range w.tx {
		for _, t := range l.qs {
			for _, a := range t.pool.Pop(t.pool.Len(), nil) {
				if f := int(a) / w.l; w.sent[f] == byTransmit {
					w.t.Fatalf("%s: kept frame %d, which the caller sent", w.op, f)
				}
				t.pool.Push(a)
			}
		}
	}
}

// finished is the frames the drivers are done with and nobody has got back.
func (w *mixedWorld) finished(q *logical) map[int]bool {
	fs := map[int]bool{}
	for _, t := range q.qs {
		for _, va := range t.cfg.Returned.peek() {
			fs[int(va-w.va)/w.l] = true
		}
		t.held.All(func(a uint64) bool { fs[int(a)/w.l] = true; return true })
	}
	return fs
}

// wait fails if one of the frames that were finished before a Reclaim has seen
// too many of them go by. A ring is asked for one frame at least in as many calls
// as there are rings, and cannot have more finished frames than twice its depth.
func (w *mixedWorld) wait(q *logical, asked int, before map[int]bool) {
	if asked == 0 {
		return
	}
	for f := range w.finished(q) {
		if !before[f] {
			continue
		}
		if w.waited[f]++; w.waited[f] > len(q.qs)*2*q.qs[0].cfg.Depth {
			w.t.Fatalf("%s: frame %d has waited for %d calls of Reclaim", w.op, f, w.waited[f])
		}
		w.n.waited = max(w.n.waited, w.waited[f])
	}
}

func (w *mixedWorld) giveBack(*logical) {
	for _, d := range w.some() {
		delete(w.caller, uint64(w.frame(d)))
		w.home(d)
	}
}

// home returns one descriptor to the queue it is from, as only the caller can.
func (w *mixedWorld) home(d packetio.Desc) {
	b := w.origin[w.frame(d)]
	for _, q := range w.rx {
		if b == &q.base {
			q.Recycle([]packetio.Desc{d})
			return
		}
	}
	for _, q := range w.tx {
		for _, t := range q.qs {
			if b == &t.base {
				t.Free([]packetio.Desc{d})
				return
			}
		}
	}
}

// look finds every frame, and fails unless each is in one place it may be in.
func (w *mixedWorld) look() {
	w.t.Helper()
	if lost := w.nowhere(); len(lost) > 0 {
		w.t.Fatalf("%s: frames %v are nowhere", w.op, lost)
	}
}

// nowhere is look, and returns the frames it did not find.
func (w *mixedWorld) nowhere() (lost []int) {
	w.t.Helper()
	for _, l := range w.lent {
		if !slices.Equal(l.slice, l.was) {
			w.t.Fatalf("%s: a queue returned %v, and the slice now says %v", w.op, l.was, l.slice)
		}
	}
	where := make([]string, len(w.origin))
	put := func(place string, off uint64) int {
		f := int(off) / w.l
		if f >= len(where) {
			w.t.Fatalf("%s: %s has offset %#x, which is no frame", w.op, place, off)
		}
		if where[f] != "" {
			w.t.Fatalf("%s: frame %d is in two places: %s and %s", w.op, f, where[f], place)
		}
		where[f] = place
		return f
	}
	vas := func(place string, list []uint64) {
		for _, va := range list {
			put(place, va-w.va)
		}
	}
	common := func(name string, b *base) {
		for _, a := range b.pool.Pop(b.pool.Len(), nil) {
			f := put(name+"'s free list", a)
			if w.origin[f] != b {
				w.t.Fatalf("%s: %s has frame %d on its free list, which is another's", w.op, name, f)
			}
			w.sent[f] = notSent
			b.pool.Push(a)
		}
		vas(name+"'s returned ring", b.cfg.Returned.peek())
		if err := b.Dead(); err != nil || b.PoolRejected() != 0 {
			w.t.Fatalf("%s: %s refused %d frames and says %v", w.op, name, b.PoolRejected(), err)
		}
	}
	for i, q := range w.rx {
		common(fmt.Sprint("receive queue ", i), &q.base)
		for _, off := range q.supplyOffsets() {
			put("a supply", off)
		}
		vas("a receive driver", w.rxPMD[i].held)
	}
	for i, l := range w.tx {
		for j, q := range l.qs {
			name := fmt.Sprintf("transmit queue %d ring %d", i, j)
			common(name, &q.base)
			vas("a transmit driver", l.pmds[j].holding)
			q.held.All(func(a uint64) bool {
				f := put(name+"'s held frames", a)
				if l.has(w.origin[f]) {
					w.t.Fatalf("%s: %s holds frame %d, which is the queue's own", w.op, name, f)
				}
				return true
			})
			out := len(l.pmds[j].holding) + q.cfg.Returned.Len()
			transmitted := q.held.Len()
			for _, va := range slices.Concat(l.pmds[j].holding, q.cfg.Returned.peek()) {
				if w.sent[int(va-w.va)/w.l] == byTransmit {
					transmitted++
				}
			}
			room := max(q.cfg.Depth-out-q.held.Len(), 0)
			if len(l.pmds[j].holding) == q.cfg.Depth && out == q.cfg.Depth && q.held.Len() == 0 {
				room = 1 // the driver may have to be offered a packet
				w.n.asked++
			}
			if out+q.held.Len() > q.cfg.Depth {
				w.n.extra++
			}
			if q.NumInFlight() != out+q.held.Len() || q.NumHeld() != q.held.Len() ||
				q.NumFreeSlots() != room || out+q.held.Len() > 2*q.cfg.Depth || transmitted > q.cfg.Depth+1 {
				w.t.Fatalf("%s: %s counts %d in flight, %d held and %d free slots, and has %d out and %d held, %d of them from Transmit",
					w.op, name, q.NumInFlight(), q.NumHeld(), q.NumFreeSlots(), out, q.held.Len(), transmitted)
			}
			// The driver says what it has, the book what it took.
			if s := &q.Stats; s.Packets.Load() != l.packets[q] || s.Bytes.Load() != l.bytes[q] ||
				s.Completed.Load()+uint64(out) != l.packets[q] || l.pmds[j].sent != int(l.packets[q]) {
				w.t.Fatalf("%s: %s counts %d packets of %d bytes and %d completed; the driver took %d, has %d out, and they are %d bytes",
					w.op, name, s.Packets.Load(), s.Bytes.Load(), s.Completed.Load(), l.pmds[j].sent, out, l.bytes[q])
			}
			if err := l.pmds[j].fault; err != nil {
				w.t.Fatalf("%s: %v", w.op, err)
			}
		}
	}
	for a := range w.caller {
		put("the caller", a*uint64(w.l))
	}
	for _, fs := range w.building {
		for f := range fs {
			put("a SendFunc", uint64(f*w.l))
		}
	}
	for f, place := range where {
		if place == "" {
			lost = append(lost, f)
		}
	}
	return lost
}
