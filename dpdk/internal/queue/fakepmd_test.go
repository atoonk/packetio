package queue

import (
	"bytes"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"os"
	"testing"

	"github.com/atoonk/packetio/dpdk/internal/mbuf"
)

// fakePMD is a poll-mode driver that behaves like a real one, including the
// parts that make DPDK awkward to put under this API. Every behaviour here was
// observed on a ConnectX-6 Dx with DPDK 23.11 during the M0 spike:
//
//   - a transmit burst may take a prefix and no more;
//   - finished buffers are not handed back when the hardware finishes with
//     them, but when the driver next looks, and it only looks inside a burst or
//     when poked;
//   - it does not look at all until enough packets have gone since the last
//     time (MLX5_TX_COMP_THRESH is 32), so a small trailing batch stays with
//     the driver however much it is poked;
//   - receive buffers are taken from the supply in all-or-nothing bulks;
//   - a freed buffer goes to the pool the mbuf names, not to the queue that
//     sent it.
//
// A fake that got any of those wrong would let a backend pass here and starve
// on hardware.
type fakePMD struct {
	region   []byte
	regionVA uint64
	l        mbuf.Layout

	// returned is where a freed mbuf goes, chosen by the pool the mbuf names.
	returned map[uint64]*Ring
	supply   *Ring

	// transmit
	accept     int // most descriptors one burst will take; 0 means all
	compThresh int // packets that must accumulate before completions are read
	holding    []uint64
	sent       int
	told       int    // what the last Poke said it has
	ring       txRing // when set, how the driver frees instead of compThresh
	wire       int    // with ring: how many of holding, the oldest, are finished
	offers     []int  // with ring: the size of every burst it was offered

	// receive
	rxOlFlags uint64
	// chained makes every delivered packet claim more than one mbuf.
	chained bool                 // what the NIC reports about each received packet
	pending [][]byte             // packets waiting to be delivered
	bulk    int                  // buffers taken from the supply at a time
	held    []uint64             // taken from the supply, not yet filled
	reset   func(mbufs []uint64) // makes them ready, if Fill does not
	noBuf   int                  // bulks the supply could not satisfy
	depth   int                  // when set, the receive ring; see post
	ahead   bool                 // with depth: keep the ring full, from a store of bulk buffers
	store   []uint64

	// for the ownership test
	refuse      bool            // take nothing, as a full ring does
	chainEvery  int             // chain every nth packet
	chainedSeqs map[uint64]bool // the packets that did span several, by the number in them
	watch       bool            // check buffers and remember what was sent
	sentBytes   [][]byte        // the packets in holding, as they were handed over
	fault       error           // what a real driver would have tripped over

	// adverse, when set, is a driver that does not keep to the rules, instead of all of this.
	adverse func(mbufs []uint64) int
	has     map[uint64]bool // the mbufs that it said it took, and has not freed since
	tooMany bool            // receive bursts say they gave more than they were asked for
}

func newFakePMD(region []byte, regionVA uint64, l mbuf.Layout) *fakePMD {
	return &fakePMD{
		region: region, regionVA: regionVA, l: l,
		returned:    map[uint64]*Ring{},
		chainedSeqs: map[uint64]bool{},
		compThresh:  32,
		bulk:        4,
	}
}

// txRing is a transmit ring that frees nothing by itself. The kinds are those of
// DPDK 23.11. wire says what the hardware has finished, and only that is freed.
type txRing struct {
	size int
	kind freeing
}

type freeing int

const (
	// onRequest frees what is finished in a burst, or when asked: igb, ena,
	// mlx5, and ixgbe, i40e and ice without a vector path.
	onRequest freeing = iota
	// whenLow frees up to 32 in a burst with a packet, when fewer than 32
	// descriptors are left, and can never fill the last: vector ixgbe, i40e,
	// ice, and iavf.
	whenLow
	// whenShort frees in a burst with a packet as many as it has no room for:
	// virtio.
	whenShort
)

func (f *fakePMD) finish(n int) { f.wire = min(f.wire+n, len(f.holding)) }

// drop frees up to n finished buffers, the oldest first.
func (f *fakePMD) drop(n int) {
	n = min(n, f.wire)
	for i, va := range f.holding[:n] {
		if f.watch && !bytes.Equal(f.packet(va), f.sentBytes[i]) {
			f.fault = errors.New("a packet changed while the driver was sending it")
		}
		f.free(va)
	}
	f.wire -= n
	f.holding = append(f.holding[:0], f.holding[n:]...)
	if f.watch {
		f.sentBytes = append(f.sentBytes[:0], f.sentBytes[n:]...)
	}
}

// burst makes room as this kind of driver does, and says how many of n packets
// there is room for then.
func (f *fakePMD) burst(n int) int {
	f.offers = append(f.offers, n)
	takes := f.takes(n)
	f.drop(f.frees(n))
	return takes
}

// frees is how many buffers a burst of n packets frees first, and takes how many
// of the packets there is room for then.
func (f *fakePMD) frees(n int) int {
	free := f.ring.size - len(f.holding)
	switch f.ring.kind {
	case whenLow:
		if n > 0 && free-1 < 32 && f.wire >= min(32, f.ring.size-1) {
			return min(32, f.wire)
		}
		return 0
	case whenShort:
		return min(max(0, n-free), f.wire)
	}
	return f.wire
}

func (f *fakePMD) takes(n int) int {
	size := f.ring.size
	if f.ring.kind == whenLow {
		size--
	}
	return min(n, size-len(f.holding)+f.frees(n))
}

func (f *fakePMD) TxBurst(mbufs []uint64) int {
	if f.adverse != nil {
		return f.misbehave(mbufs)
	}
	if f.ring.size > 0 {
		n := f.burst(len(mbufs))
		if f.refuse {
			n = 0
		}
		mbufs = mbufs[:n]
		f.holding = append(f.holding, mbufs...)
		f.sent += n
		if f.watch {
			for _, va := range mbufs {
				f.look(va)
				f.sentBytes = append(f.sentBytes, bytes.Clone(f.packet(va)))
			}
		}
		return n
	}
	f.completions() // a real driver reads completions at the top of a burst
	n := len(mbufs)
	if f.refuse {
		n = 0
	}
	if f.accept > 0 && n > f.accept {
		n = f.accept
	}
	f.holding = append(f.holding, mbufs[:n]...)
	f.sent += n
	if f.watch {
		for _, va := range mbufs[:n] {
			f.look(va)
			f.sentBytes = append(f.sentBytes, bytes.Clone(f.packet(va)))
		}
	}
	return n
}

// misbehave is adverse, and keeps account of what the driver has.
func (f *fakePMD) misbehave(mbufs []uint64) int {
	if f.has == nil {
		f.has = map[uint64]bool{}
	}
	for _, va := range mbufs {
		f.has[va] = true // it may free them in this call
	}
	n := f.adverse(mbufs)
	for _, va := range mbufs[max(0, min(n, len(mbufs))):] {
		delete(f.has, va)
	}
	return n
}

// look checks what drivers rely on in an mbuf they are given.
func (f *fakePMD) look(va uint64) {
	m := int(va - f.regionVA)
	pool := mbuf.Pool(f.region, m)
	if err := checkMbuf(f.region, m, pool); err != nil && f.fault == nil {
		f.fault = err
	}
	if mbuf.OlFlags(f.region, m) == ^uint64(0) && f.fault == nil {
		f.fault = errors.New("the driver was given the flags that free left there")
	}
	if f.returned[pool] == nil && f.fault == nil {
		f.fault = fmt.Errorf("the driver was given an mbuf of pool %#x", pool)
	}
}

func (f *fakePMD) Poke(held int) bool {
	f.told = held
	if f.ring.size > 0 {
		if f.ring.kind == onRequest {
			f.drop(f.wire)
		}
		return true
	}
	f.completions()
	return true
}

// completions hands back everything the driver holds, but only once enough has
// accumulated. Below the threshold it does nothing at all, which is the trap.
func (f *fakePMD) completions() {
	if len(f.holding) < f.compThresh {
		return
	}
	f.release()
}

func (f *fakePMD) release() {
	for i, va := range f.holding {
		if f.watch && !bytes.Equal(f.packet(va), f.sentBytes[i]) {
			f.fault = errors.New("a packet changed while the driver was sending it")
		}
		f.free(va)
	}
	f.holding, f.sentBytes, f.wire = f.holding[:0], f.sentBytes[:0], 0
}

// packet is what an mbuf handed over for sending describes.
func (f *fakePMD) packet(va uint64) []byte {
	m := int(va - f.regionVA)
	at := m + f.l.MbufSize + int(mbuf.DataOff(f.region, m))
	return f.region[at : at+int(mbuf.PktLen(f.region, m))]
}

// stop is the port being stopped: every buffer the driver has goes back.
func (f *fakePMD) stop() {
	f.release()
	f.unuse()
}

// unuse gives back the receive buffers nothing arrived in.
func (f *fakePMD) unuse() int {
	n := len(f.held)
	for _, va := range f.held {
		f.free(va)
	}
	f.held = f.held[:0]
	return n
}

var offsets = mbuf.Offsets()

// free returns one mbuf to the pool it names, exactly as rte_mempool_put does.
func (f *fakePMD) free(va uint64) {
	delete(f.has, va)
	m := int(va - f.regionVA)
	p := mbuf.Pool(f.region, m)
	r := f.returned[p]
	if r == nil {
		panic("the driver freed an mbuf into a pool nothing registered")
	}
	// What drivers leave behind. Only one segment, no next one, one reference, the pool
	// and that no other memory is attached are certain in an mbuf that has been freed.
	f.region[m+offsets["port"]] ^= 0x55
	binary.NativeEndian.PutUint16(f.region[m+offsets["data_off"]:], uint16(va>>7)|1)
	binary.NativeEndian.PutUint32(f.region[m+offsets["pkt_len"]:], 0xdeadbeef)
	binary.NativeEndian.PutUint16(f.region[m+offsets["data_len"]:], 0xbeef)
	mbuf.SetOlFlags(f.region, m, ^mbuf.Elsewhere)
	if !r.PushOne(va) {
		panic("a returned ring overflowed: the backend sized it too small and lost a frame")
	}
}

// getBulk is what the mempool does for a driver.
func (f *fakePMD) getBulk(buf []uint64, n int) bool {
	if !f.supply.PopBulk(buf, n) {
		return false
	}
	if f.reset != nil {
		f.reset(buf[:n])
	}
	return true
}

// take gets one buffer from the supply, in bulks, all or nothing.
func (f *fakePMD) take() (uint64, bool) {
	if len(f.held) == 0 {
		buf := make([]uint64, f.bulk)
		if !f.getBulk(buf, f.bulk) {
			f.noBuf++
			return 0, false
		}
		f.held = append(f.held, buf...)
	}
	va := f.held[0]
	f.held = f.held[1:]
	return va, true
}

// post keeps the receive ring full, and reports whether the driver would hand out
// a packet now. It wants the new buffers first: bulk of them once that many are
// missing, or with bulk 0 all that are missing at once, as virtio does.
func (f *fakePMD) post() bool {
	if f.ahead && len(f.held) == f.depth {
		if len(f.store) == 0 {
			buf := make([]uint64, f.bulk)
			if !f.getBulk(buf, f.bulk) {
				f.noBuf++
				return false
			}
			f.store = buf
		}
		f.held = append(f.held, f.store[0])
		f.store = f.store[1:]
		return true
	}
	for {
		missing := f.depth - len(f.held)
		n := f.bulk
		if n == 0 {
			n = missing
		}
		if missing == 0 || missing < f.bulk {
			return true
		}
		buf := make([]uint64, n)
		if !f.getBulk(buf, n) {
			f.noBuf++
			return f.bulk == 0 && len(f.held) > 0 // virtio hands out what it has
		}
		f.held = append(f.held, buf...)
	}
}

func (f *fakePMD) RxBurst(out []uint64) int {
	if len(out) > 8 && len(out)%8 != 0 { // tests of a few packets ask for a few
		panic(fmt.Sprintf("asked for %d packets, and some drivers want a multiple of 8", len(out)))
	}
	if f.tooMany && len(f.pending) == 0 {
		return len(out) + 1
	}
	if f.depth > 0 {
		n := 0
		for n < len(out) && len(f.pending) > 0 && f.post() && len(f.held) > 0 {
			va := f.held[0]
			f.held = f.held[1:]
			m := int(va - f.regionVA)
			mbuf.PrepareTx(f.region, m, mbuf.Pool(f.region, m), uint16(f.l.Headroom), uint32(len(f.pending[0])))
			f.pending = f.pending[1:]
			out[n] = va
			n++
		}
		return n
	}
	n := 0
	for n < len(out) && len(f.pending) > 0 {
		va, ok := f.take()
		if !ok {
			break
		}
		if f.watch && f.fault == nil {
			f.fault = checkMbuf(f.region, int(va-f.regionVA), poolA)
		}
		pkt := f.pending[0]
		f.pending = f.pending[1:]

		m := int(va - f.regionVA)
		frame := m - f.l.ObjHeader
		at := frame + f.l.BufferOffset(0) + f.l.Headroom
		copy(f.region[at:], pkt)
		mbuf.PrepareTx(f.region, m, mbuf.Pool(f.region, m), uint16(f.l.Headroom), uint32(len(pkt)))
		mbuf.SetOlFlags(f.region, m, f.rxOlFlags)
		chained := f.chained
		if f.chainEvery > 0 {
			if seq := binary.LittleEndian.Uint64(pkt); seq%uint64(f.chainEvery) == 0 {
				chained = true
			}
		}
		if chained {
			// A packet spanning several mbufs, which this backend refuses:
			// two or three, or fewer when the supply runs dry. With no second
			// buffer at all it is an ordinary packet.
			segs, last := uint16(1), m
			for more := 1 + n%2; more > 0; more-- {
				next, ok := f.take()
				if !ok {
					break
				}
				if f.watch && f.fault == nil {
					f.fault = checkMbuf(f.region, int(next-f.regionVA), poolA)
				}
				mbuf.SetNext(f.region, last, next)
				last = int(next - f.regionVA)
				segs++
			}
			if segs > 1 {
				mbuf.SetNbSegs(f.region, m, segs)
				if f.chainEvery > 0 {
					f.chainedSeqs[binary.LittleEndian.Uint64(pkt)] = true
				}
			}
		}
		out[n] = va
		n++
	}
	return n
}

// deliver queues packets for the next receive bursts.
func (f *fakePMD) deliver(pkts ...[]byte) { f.pending = append(f.pending, pkts...) }

// rig is a region, its layout and the rings, built the way the real backend
// builds them: one region, each queue owning a disjoint run of frames.
type rig struct {
	region   []byte
	regionVA uint64
	l        mbuf.Layout
	pmd      *fakePMD

	// sender, when set, is what the transmit queues send plain batches with.
	sender func(r *rig, poolVA uint64) DescSender
	// receiver, when set, is what receive queues receive with.
	receiver func(r *rig) DescReceiver
	// into, when set, is what they do ReceiveInto with.
	into func(r *rig, supply, returned *Ring) IntoReceiver
	// resets is whether the mempool makes receive buffers ready.
	resets bool
}

// receivedInC is how many receive calls C was given, so that a test can tell that it was.
var receivedInC int

const testRegionVA = 0x7f0000000000

// testStride is the distance between the frames of a rig.
var testStride int

// testStrides are the distances that every test here runs with: frames end to end, as a
// device has them that cannot do better, and frames a cache line further apart.
var testStrides = []int{2048, 2048 + 64}

// divisor is more than one under the race detector.
var divisor = 1

// rounds is how often the longest tests repeat what they would do n times.
func rounds(n int) int { return n / divisor }

func TestMain(m *testing.M) {
	flag.Parse()
	for _, testStride = range testStrides {
		fmt.Printf("frames of 2048 bytes, %d apart\n", testStride)
		if code := m.Run(); code != 0 {
			os.Exit(code)
		}
	}
}

func newRig(t testing.TB, frames int) *rig {
	t.Helper()
	return newRigAt(t, frames, func([]byte) uint64 { return testRegionVA })
}

// ringPlaces is how large a transmit queue's returned ring is.
var ringPlaces = 1024

// newRigAt is newRig with the region at an address of the caller's choosing.
func newRigAt(t testing.TB, frames int, at func(region []byte) uint64) *rig {
	t.Helper()
	l := mbuf.Layout{FrameSize: 2048, Stride: testStride, ObjHeader: 64, MbufSize: mbuf.Size, Headroom: 128}
	if err := l.Validate(); err != nil {
		t.Fatal(err)
	}
	region := make([]byte, frames*l.Stride)
	r := &rig{region: region, regionVA: at(region), l: l}
	r.pmd = newFakePMD(r.region, r.regionVA, l)
	// The mempool's initialiser writes each mbuf's buffer once at open; the
	// backend relies on it having happened.
	for i := 0; i < frames; i++ {
		frame := i * l.Stride
		m := l.MbufOffset(frame)
		mbuf.SetBuffer(r.region, m,
			r.regionVA+uint64(l.BufferOffset(frame)),
			r.regionVA+uint64(l.BufferOffset(frame)),
			uint16(l.BufferLen()))
	}
	return r
}

// frameOf is where the frame an offset is in starts, by division.
func (r *rig) frameOf(off uint64) uint64 { return off - off%uint64(r.l.Stride) }

// tx builds a transmit queue owning frames [first, first+n).
func (r *rig) tx(t testing.TB, poolVA uint64, first, n, depth int) *Tx {
	t.Helper()
	return r.txOffload(t, poolVA, first, n, depth, false, false)
}

// txOffload is tx with the device's offloads declared, for the cases that turn
// on what the device took rather than what was asked for.
func (r *rig) txOffload(t testing.TB, poolVA uint64, first, n, depth int, csum, tso bool) *Tx {
	t.Helper()
	ret, err := NewRing(ringPlaces)
	if err != nil {
		t.Fatal(err)
	}
	*ret.head, *ret.tail = 1<<32-100, 1<<32-100 // the indices pass 2^32 one day
	r.pmd.returned[poolVA] = ret
	var sender DescSender
	if r.sender != nil {
		sender = r.sender(r, poolVA)
	}
	framer, _ := sender.(FrameSender)
	copier, _ := sender.(Copier)
	if c, _ := copier.(interface{ reuse(first, frames int) }); c != nil {
		c.reuse(first, n)
	}
	q, err := NewTx(Config{
		Region: r.region, RegionVA: r.regionVA, Layout: r.l, PoolVA: poolVA,
		FirstFrame: first, Frames: n, Depth: depth,
		Returned: ret, PMD: r.pmd,
		Checksums: csum, TSO: tso, Sender: sender, Framer: framer, Copier: copier,
	})
	if err != nil {
		t.Fatal(err)
	}
	return q
}

// rx builds a receive queue owning frames [first, first+n).
func (r *rig) rx(t testing.TB, poolVA uint64, first, n, depth int) *Rx {
	return r.rxSupply(t, poolVA, first, n, depth, 1024)
}

// rxSupply is rx with a supply ring of a chosen size, for the cases where the
// supply is the thing that runs short.
func (r *rig) rxSupply(t testing.TB, poolVA uint64, first, n, depth, supply int) *Rx {
	t.Helper()
	sup, err := NewRing(supply)
	if err != nil {
		t.Fatal(err)
	}
	ret, err := NewRing(max(1024, supply))
	if err != nil {
		t.Fatal(err)
	}
	r.pmd.returned[poolVA] = ret
	r.pmd.supply = sup
	var receiver DescReceiver
	if r.receiver != nil {
		receiver = r.receiver(r)
	}
	var into IntoReceiver
	if r.into != nil {
		into = r.into(r, sup, ret)
	}
	if r.resets {
		r.pmd.reset = func(mbufs []uint64) { // eal's tests hold the real one to this
			for _, va := range mbufs {
				mbuf.ResetRx(r.region, int(va-r.regionVA), mbuf.Headroom, poolVA)
			}
		}
	}
	q, err := NewRx(Config{
		Region: r.region, RegionVA: r.regionVA, Layout: r.l, PoolVA: poolVA,
		FirstFrame: first, Frames: n, Depth: depth,
		Supply: sup, Returned: ret, SupplyResets: r.resets, PMD: r.pmd, Receiver: receiver, Into: into,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, in := range []any{receiver, into} {
		if in, ok := in.(interface{ of(*Rx) }); ok {
			in.of(q)
		}
	}
	return q
}
