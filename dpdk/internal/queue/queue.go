package queue

import (
	"errors"
	"fmt"
	"slices"
	"sync/atomic"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk/internal/count"
	"github.com/atoonk/packetio/dpdk/internal/mbuf"
	"github.com/atoonk/packetio/internal/fifo"
	"github.com/atoonk/packetio/internal/pool"
)

// PMD is the driver, as this package needs it: three calls, each a single cgo
// crossing in production and none of them per packet. The two bursts are for
// the work done in Go; a DescSender and a DescReceiver make their own.
//
// Measured on a ConnectX-6 Dx, a crossing costs about 36 ns. Over a batch of 64
// that is under a nanosecond a packet, which is why the whole design is built
// around keeping the crossings per batch rather than per frame.
type PMD interface {
	// TxBurst hands mbuf addresses to the driver and returns how many it
	// accepted, always a prefix. The driver owns those buffers until it frees
	// them, which it does into the mempool each mbuf names. It is one call of the driver,
	// with no more packets than Config.Most.
	TxBurst(mbufs []uint64) int

	// RxBurst fills out with the addresses of received mbufs and returns how
	// many. The driver takes the buffers it needs from the supply ring.
	RxBurst(out []uint64) int

	// Poke asks the driver to look at its transmit completions now.
	//
	// It exists because DPDK has no way to say "give me back what you have
	// finished with". A PMD processes completions inside its own transmit
	// burst and nowhere else, so a queue that has stopped sending never gets
	// its last frames back. On mlx5, rte_eth_tx_done_cleanup is not
	// implemented at all and rte_eth_tx_descriptor_status is what runs the
	// completion handler; either way it is one call, on the idle path only.
	//
	// held is how many frames the driver has. It returns whether it asked.
	Poke(held int) bool
}

// DescSender does the whole of an ordinary transmit in one call into C: check
// each descriptor, write its mbuf, and offer them to the driver in one burst.
//
// It stops at the first descriptor transmit would refuse, and valid is how many
// came before that one. sent is how many of those the driver took, and bytes
// what is in them. scratch has room for as many addresses as there are
// descriptors, and out is how many frames are in flight. Neither slice is kept.
//
// With a fault, here and in the next two, sent is what the driver says, and scratch the
// batch as it left it.
type DescSender interface {
	SendDescs(descs []packetio.Desc, scratch []uint64, out int) (valid, sent int, bytes uint64, fault count.Fault)
}

// FrameSender sends packets that are in the queue's own frames, so there is
// nothing to check: it writes the mbuf of each, for the packet that starts after
// the headroom and is as long as lens says, and offers them to the driver in one
// burst. It returns how many the driver took. scratch has room for as many
// addresses.
//
// It also counts, because the first locked instruction after a burst waits for
// the write that told the NIC about it.
type FrameSender interface {
	SendFrames(frames []uint64, lens []uint32, scratch []uint64, c *count.Tx) (sent int, fault count.Fault)
}

// Copier does the whole of an ordinary TransmitFrom in one call into C: it copies the
// packet of each entry of from into a frame, writes the mbufs, offers them to the driver
// in one burst, and counts, also what it took out of the ring.
//
// For the first reuse packets it takes the next frames out of the Returned ring. If
// one of those is not this queue's own it does nothing at all, and ok is false. The
// other frames start where frames says.
//
// It stops at the first entry that names no whole packet inside mem that a frame can
// carry. valid is how many there are before it, and sent how many of those the driver
// took. from and scratch are long enough for all of them, and scratch has all their
// mbufs afterwards. Nothing is kept.
type Copier interface {
	CopyFrames(mem []byte, from []packetio.Desc, reuse int, frames, scratch []uint64, c *count.Tx) (valid, sent int, fault count.Fault, ok bool)
}

// DescReceiver does the whole of an ordinary receive in one call into C: one
// burst, and a descriptor for each packet in it.
//
// n is how many descriptors it wrote, and bytes what is in them. The mbufs of
// packets Receive must refuse, or that are not in this queue's own frames, it only
// lists: they are the first refused entries of scratch, and the queue deals
// with them. scratch is as long as out. Neither slice is kept. tooMany is whether the
// driver says that it gave more than it was asked for; then there is nothing else.
type DescReceiver interface {
	RecvDescs(out []packetio.Desc, scratch []uint64) (n, refused int, bytes uint64, tooMany bool)
}

// IntoReceiver does the whole of a receive into the caller's memory in one call into
// C: bursts of 8 to 32 until one comes back short, a copy of each packet, and its
// buffer put back at the end of the supply.
//
// It checks all entries first, and Bad is all it says when one is no good. It stops
// at a packet that is not a good one in a buffer of this queue's own. Those from Seen
// up to Got are in scratch for the queue to deal with, in order. No more packets are
// taken than there are entries, or scratch has room for. Nothing is kept.
//
// out is how many buffers the driver and the supply have between them. If the driver gave
// more than it can have had, Excess is all it says.
type IntoReceiver interface {
	CopyBurst(mem []byte, into []packetio.Desc, scratch []uint64, out int) count.Into
}

// Config describes one queue's share of a device.
type Config struct {
	// Region is the frame memory, and RegionVA the address the same memory is
	// known by to the driver and to the mempool. Subtracting one from the other
	// is how an address the driver returns becomes an offset this package can
	// index -- the only pointer arithmetic in the backend, done once per batch.
	Region   []byte
	RegionVA uint64

	// Layout says where the mbuf and the packet sit inside a frame.
	Layout mbuf.Layout

	// PoolVA is this queue's rte_mempool, which every frame it hands to the
	// driver is stamped with so that the driver frees it back here.
	PoolVA uint64

	// FirstFrame and Frames are this queue's slice of the region, in frames.
	// Queues never share a frame: that is what lets their free lists run
	// without a lock.
	FirstFrame int
	Frames     int

	// Depth is the driver's descriptor ring depth. A transmit queue can have up to twice
	// as many frames out: some of them are finished and have not been taken back.
	Depth int

	// Supply is the ring the driver draws receive buffers from, and Returned
	// the ring it frees finished buffers into. A transmit queue uses only
	// Returned; a receive queue uses both.
	Supply   *Ring
	Returned *Ring

	// SupplyResets says that whoever takes a buffer from the supply for the
	// driver makes its mbuf ready first, as the real mempool does. Otherwise
	// Fill does.
	SupplyResets bool

	// Checksums says the device took transmit checksum offload, so plain
	// Transmit should ask the NIC to compute them, and TSO that it took
	// segmentation. Both are what the device actually accepted at configure
	// time, never what was asked for.
	Checksums bool
	TSO       bool

	PMD PMD

	// Most is how many packets the driver can be offered in one call. A larger batch goes
	// in several. Zero is any number.
	Most int

	// Name says in an error which queue this is, for a person.
	Name string

	// Sender, where there is one, sends the batches that ask nothing of the
	// NIC. Without it, and for every batch with an offload in it, the same
	// work is done here in Go.
	Sender DescSender

	// Framer, where there is one, sends the batches of SendFunc that ask
	// nothing of the NIC. Without it they go the way of Alloc and Transmit.
	Framer FrameSender

	// Copier, where there is one, sends the batches of TransmitFrom that ask
	// nothing of the NIC. Without it they go the way of SendFunc.
	Copier Copier

	// Receiver, where there is one, receives. Without it the same work is done
	// here in Go.
	Receiver DescReceiver

	// Into, where there is one, receives into the caller's memory. Without it the
	// same work is done here in Go. It needs SupplyResets.
	Into IntoReceiver
}

func (c Config) validate() error {
	if err := c.Layout.Validate(); err != nil {
		return err
	}
	switch {
	case len(c.Region) == 0:
		return fmt.Errorf("dpdk: a queue with no region")
	case len(c.Region)%c.Layout.Stride != 0:
		// Checked once here so the packet path need not: a descriptor that
		// stays inside its own frame is then inside the region by construction.
		return fmt.Errorf("dpdk: a region of %d bytes is not a whole number of frames %d bytes apart",
			len(c.Region), c.Layout.Stride)
	case c.Frames <= 0:
		return fmt.Errorf("dpdk: a queue with %d frames", c.Frames)
	case (c.FirstFrame+c.Frames)*c.Layout.Stride > len(c.Region):
		return fmt.Errorf("dpdk: frames %d..%d run past the %d-byte region",
			c.FirstFrame, c.FirstFrame+c.Frames, len(c.Region))
	case c.Depth <= 0:
		return fmt.Errorf("dpdk: a queue of depth %d", c.Depth)
	case c.Returned == nil:
		return fmt.Errorf("dpdk: a queue with no returned ring")
	case c.PMD == nil:
		return fmt.Errorf("dpdk: a queue with no driver")
	case c.Into != nil && !c.SupplyResets:
		return fmt.Errorf("dpdk: a queue that receives in C needs a supply that makes buffers ready")
	}
	return nil
}

// base is the common half of both directions: the region, the layout, the free
// list, and the arithmetic that turns addresses into frames and back.
type base struct {
	cfg    Config
	region []byte
	l      mbuf.Layout
	pool   *pool.Frames

	// These are captured rather than read through the config on every
	// descriptor: this is the packet path. bufLen is what follows bufStart in a
	// frame, and stops short of the next frame where the layout leaves a gap.
	regionLen uint64
	spacing   pool.Spacing
	dataStart uint64
	bufStart  uint64
	bufLen    uint64
	mbufVA    uint64 // where the driver knows the mbuf of the region's first frame

	// scratch reused by every call so nothing allocates per batch.
	addrs []uint64
	descs []packetio.Desc
	mbufs []uint64
	// burst is the receive burst's own array. It used to share mbufs, and
	// that sharing was a bug that cost a third of the receive rate: Fill
	// truncates mbufs to what it posts, and Receive clamped its burst to
	// len(mbufs) -- so a Fill that topped the supply up by five frames capped
	// every following burst at five packets, and the loop paid a cgo
	// crossing's fixed cost over five packets instead of sixty-four.
	burst []uint64

	closed atomic.Bool

	// dead is the first ownership-invariant violation, latched forever. The
	// owner sets it and a monitoring goroutine reads it through Dead, which
	// is why it is an atomic pointer rather than a plain error.
	dead atomic.Pointer[error]

	// first is that of the queues joined to this one, or nil if there are none.
	first *atomic.Pointer[error]

	// lost is Lost of the Returned ring, here because failed reads it so often.
	lost *uint32
}

// initBase fills a queue's embedded base in place. In place rather than by
// value because base holds atomics now, and a struct with atomics must never
// be copied -- go vet said so the moment it was tried.
func initBase(b *base, cfg Config) error {
	if err := cfg.validate(); err != nil {
		return err
	}
	l := cfg.Layout
	b.cfg = cfg
	b.lost = &cfg.Returned.at.Lost
	b.region = cfg.Region
	b.l = l
	b.pool = pool.New(cfg.FirstFrame, cfg.Frames, l.Stride)
	b.regionLen = uint64(len(cfg.Region))
	b.spacing = pool.NewSpacing(l.Stride)
	b.dataStart = uint64(l.DataStart())
	b.bufStart = uint64(l.ObjHeader + l.MbufSize)
	b.bufLen = uint64(l.BufferLen())
	b.mbufVA = cfg.RegionVA + uint64(l.ObjHeader)
	n := max(cfg.Depth, SmallestBurst)
	b.addrs = make([]uint64, 0, 2*n) // see roomForOwn
	b.descs = make([]packetio.Desc, 0, n)
	b.mbufs = make([]uint64, n)
	b.burst = make([]uint64, n)
	return nil
}

// descOK reports whether a descriptor names at least one byte inside the packet
// area of one frame.
//
// pio_tx_send in burst.c makes the same check for the batches C sends. Change
// both: TestSendInCMatchesGo compares them.
//
// It is the check BACKENDS.md requires of every backend, with one thing to say
// beyond the mlx5 version it is modelled on: a frame here begins with the
// mempool's object header and the mbuf itself, so a descriptor must not only
// stay inside its frame but stay out of the first 192 bytes of it. A length
// running past the frame would put the neighbouring frames on the wire; an
// address below the buffer would have the NIC transmit the mbuf header, and
// then the driver would free a buffer whose header the packet had overwritten.
//
// The arithmetic subtracts rather than adds, because on a forwarding path the
// length came from the hardware, and an addition on the left of the comparison
// is how this kind of check goes wrong. Below the buffer the subtraction wraps
// to more than any buffer holds, so one comparison covers both ends of it.
// Subtracting one from the length folds the zero-length case in the same way:
// zero wraps to the largest uint64 and fails.
func (b *base) descOK(d packetio.Desc) bool {
	if d.Addr >= b.regionLen {
		return false
	}
	within := d.Addr - b.frameOf(d.Addr) - b.bufStart
	if within >= b.bufLen {
		return false
	}
	return uint64(d.Len)-1 < b.bufLen-within
}

// frameOf is the start of the frame an address is in, and mbufOf that frame's
// mbuf. Both run once per packet.
func (b *base) frameOf(addr uint64) uint64 { return b.spacing.Base(addr) }

func (b *base) mbufOf(addr uint64) int {
	return int(b.frameOf(addr)) + b.l.ObjHeader
}

// offsetOfVA turns an address the driver handed back into the offset of that
// mbuf in the region. It is the inverse of the one addition made on the way out.
func (b *base) offsetOfVA(va uint64) (int, bool) {
	if va < b.cfg.RegionVA {
		return 0, false
	}
	off := va - b.cfg.RegionVA
	if off >= b.regionLen {
		return 0, false
	}
	return int(off), true
}

// ownFrame is the frame whose mbuf the driver knows at va, or false if that is not
// exactly the mbuf of one of this queue's own frames. Any other address inside a frame
// must not be rounded down to it, or the frame would have two owners.
func (b *base) ownFrame(va uint64) (uint64, bool) {
	off, ok := b.offsetOfVA(va)
	if !ok || !b.Owns(uint64(off)) || off != b.mbufOf(uint64(off)) {
		return 0, false
	}
	return b.frameOf(uint64(off)), true
}

// Region is the frame memory this queue draws on.
func (b *base) Region() []byte { return b.region }

// Owns reports whether an address lies inside this queue's slice of the
// region -- the frames its pool covers. A wrapper that fans several hardware
// queues out behind one logical queue uses it to route a descriptor back to
// the queue whose pool the frame belongs to.
func (b *base) Owns(addr uint64) bool {
	lo := uint64(b.cfg.FirstFrame) * uint64(b.l.Stride)
	hi := lo + uint64(b.cfg.Frames)*uint64(b.l.Stride)
	return addr >= lo && addr < hi
}

// NumFreeFrames is how many frames are on this queue's free list.
func (b *base) NumFreeFrames() int { return b.pool.Len() }

// PoolRejected is how many frames the pool refused: foreign, misaligned, or
// already free. Anything but zero is a bug above this layer.
func (b *base) PoolRejected() uint64 { return b.pool.Rejected() }

// Close stops the queue. Every method afterwards returns nothing rather than
// touching memory the device may have taken away.
func (b *base) Close() { b.closed.Store(true) }

// Closed reports whether Close has been called.
func (b *base) Closed() bool { return b.closed.Load() }

// fail latches the first fatal error. It is for events after which this
// package can no longer prove where every frame is; from then on the queue
// reports itself dead rather than pretending to be healthy while it leaks.
func (b *base) fail(reason error) {
	name := b.cfg.Name
	if name != "" {
		name += ": "
	}
	advice := ". Close the device and open it again"
	if errors.Is(reason, errElsewhere) {
		advice = "" // the driver would do the same again
	}
	err := fmt.Errorf("%w: %s%w%s", packetio.ErrQueueFailed, name, reason, advice)
	p := &err
	if b.first != nil && !b.first.CompareAndSwap(nil, p) {
		p = b.first.Load()
	}
	b.dead.CompareAndSwap(nil, p)
}

// failed is whether the queue is out of service, for its owner. dead says so, and it is the
// only thing that does; but the driver can only leave a mark when what it frees does not fit
// the returned ring, and that is looked for here. So everyone who is about to rely on that
// ring asks this, after they have read how much is in it. The queue must not be closed, or
// the ring may be gone.
func (b *base) failed() bool {
	return b.dead.Load() != nil || atomic.LoadUint32(b.lost) != 0 && b.overflowed()
}

// overflowed ends the queue, and is true. It is apart so that failed can be inlined, which
// every batch asks several times.
//
//go:noinline
func (b *base) overflowed() bool {
	b.Overflowed()
	return true
}

// state is Dead for the queue's owner, who can look at the ring first: see failed.
func (b *base) state() error {
	if !b.closed.Load() {
		b.failed()
	}
	return b.Dead()
}

// Overflowed ends the queue because the driver's frees did not fit the returned ring. A
// monitoring goroutine that has seen the mark calls it, too.
func (b *base) Overflowed() { b.fail(errOverflow) }

var errOverflow = errors.New("the driver freed so many frames that they did not fit the returned ring")

// Failures is 1 if the queue has failed, or 0.
func (b *base) Failures() uint64 {
	if b.dead.Load() != nil {
		return 1
	}
	return 0
}

// Dead is the latched fatal error, or nil. Safe from any goroutine.
func (b *base) Dead() error {
	if p := b.dead.Load(); p != nil {
		return *p
	}
	return nil
}

// ---------------------------------------------------------------- transmit

// TxStats counts what a transmit queue has done.
//
// The fields are atomics so that a monitoring goroutine may read them while
// the owner drives the queue. The owner adds once per batch, never per packet:
// a few uncontended atomic adds in Go, and plain stores where C counts.
type TxStats struct {
	// InFlight in here is how many frames the driver took and has not given
	// back, as far as this queue has looked.
	count.Tx
	RingFull  atomic.Uint64
	PoolEmpty atomic.Uint64
	BadDesc   atomic.Uint64
	// BadOffload counts Offloads refused: metadata that does not describe the
	// packet it came with, or asks for work this device does not do.
	BadOffload atomic.Uint64
	Pokes      atomic.Uint64
	Foreign    atomic.Uint64 // addresses returned that this region does not contain
}

// Tx is one transmit queue.
type Tx struct {
	base
	batch  []packetio.Desc // for the Sender
	work   *sendWork       // for the Framer and the Copier; nil while SendFunc has it
	inner  *sendWork       // for the Copier while SendFunc has work, once that was needed
	joined []*Tx           // with this one, or nil; see Join

	// After SendFunc offered more than the driver took: how many it tries with, or
	// 0, how many calls it waits before it tries more, and that wait itself. See
	// roomToBuild and took.
	probe, wait, pause int

	// shared is whether Transmit has ever sent anything. From then on a frame the driver
	// frees may be the caller's or another queue's, and Complete has to look.
	shared bool

	// own is what AllocOwn returns. It is not descs, because the caller may
	// still be using what Alloc returned.
	own []packetio.Desc

	// held is frames of other queues that Complete found finished, until
	// Reclaim hands them over. It never outgrows the depth and one more,
	// because these frames count against the depth too: see NumFreeSlots.
	// heldN is its length, for Stats.
	held  fifo.Queue[uint64]
	heldN atomic.Int64

	lent    []bool   // in the checked build: which of the region's frames the driver has
	batchOf []uint64 // and scratch for offered

	Stats TxStats
}

// NewTx builds a transmit queue over one slice of the region.
func NewTx(cfg Config) (*Tx, error) {
	t := &Tx{}
	if err := initBase(&t.base, cfg); err != nil {
		return nil, err
	}
	t.held = fifo.New[uint64](cfg.Depth + 1)
	t.own = make([]packetio.Desc, 0, cap(t.descs))
	if pool.Checked() {
		t.lent = make([]bool, int(t.regionLen)/t.l.Stride)
	}
	if cfg.Sender != nil {
		t.batch = make([]packetio.Desc, cfg.Depth)
	}
	if cfg.Framer != nil || cfg.Copier != nil {
		t.work = newSendWork(cfg.Depth)
	}
	return t, nil
}

// Alloc takes up to n frames from the free list and returns descriptors naming
// the packet area of each, with the headroom already reserved.
//
// It never returns more than there is room for in the ring. The driver may still
// take fewer, and the rest is then the caller's.
func (t *Tx) Alloc(n int) []packetio.Desc {
	if t.closed.Load() {
		return nil
	}
	return t.alloc(n, t.freeSlots(0), (*pool.Frames).Pop, &t.descs)
}

// AllocOwn is Alloc for a batch whose descriptors the caller never sees. Those
// frames do not come out of Reclaim, and the last slice Alloc returned stays as it
// is.
func (t *Tx) AllocOwn(n int) []packetio.Desc {
	return t.alloc(n, t.NumFreeSlots(), (*pool.Frames).PopOwn, &t.own)
}

func (t *Tx) alloc(n, room int, pop func(*pool.Frames, int, []uint64) []uint64, scratch *[]packetio.Desc) []packetio.Desc {
	if t.closed.Load() || n <= 0 || t.failed() {
		return nil
	}
	if n > room {
		if room == 0 {
			t.Stats.RingFull.Add(1)
			return nil
		}
		n = room
	}
	if have := t.pool.Len(); n > have {
		if have == 0 {
			t.Stats.PoolEmpty.Add(1)
			return nil
		}
		n = have
	}
	t.addrs = pop(t.pool, n, t.addrs[:0])
	descs := (*scratch)[:0]
	for _, frame := range t.addrs {
		descs = append(descs, packetio.Desc{Addr: frame + t.dataStart})
	}
	*scratch = descs
	return descs
}

// Transmit hands descriptors to the driver and returns how many it took, always
// a prefix.
//
// Frames in the prefix belong to the driver until it frees them; frames in the
// rest still belong to the caller. The mbuf of each is written first -- where
// its packet starts, how long it is, and which pool to free it into -- and then
// the whole batch goes across in one call.
//
// Where the device was opened with checksum offload, each packet's headers are
// read here and the NIC is asked to compute its checksums. A packet this
// package cannot parse is sent as it stands, with whatever checksums the caller
// wrote: that is the behaviour of every other backend, and refusing it would
// make an ARP frame an error.
//
// If the driver breaks the rules while it has the batch the queue fails, and it is not known
// whose the frames are. All that were offered then count as the prefix, sent or not, so that
// nobody uses them again. If the queue has failed before the driver gets the batch, the
// result is zero and the frames are still the caller's.
func (t *Tx) Transmit(descs []packetio.Desc) int {
	gone, _ := t.transmitShared(descs, nil)
	return gone
}

// transmitShared is transmit for frames that may be the caller's or another queue's.
func (t *Tx) transmitShared(descs []packetio.Desc, offs []packetio.Offload) (gone int, err error) {
	if t.closed.Load() {
		return 0, packetio.ErrClosed
	}
	// If this queue has only sent its own frames so far, a frame of another queue that comes
	// back is one that it did not send. After this batch it might be one that it did.
	if !t.shared && t.cfg.Returned.Len() > 0 && !t.failed() {
		t.waitingOwn()
	}
	was := t.shared
	t.shared = true
	_, gone, err = t.transmit(descs, offs, t.freeSlots(0))
	t.shared = was || gone > 0
	return gone, err
}

// TransmitOffload is Transmit with segmentation and checksum metadata for each
// frame, so a super-frame is cut up by the NIC rather than here.
//
// It returns the accepted prefix and an error naming the first descriptor whose
// Offload it refused. A zero Offload sends an ordinary frame. What the device
// cannot do is ErrUnsupported rather than something quietly weaker: a caller
// asking for segmentation and getting a 64 KB frame on the wire has no way to
// notice until the far end does.
//
// If the queue fails, the count is as for Transmit.
func (t *Tx) TransmitOffload(descs []packetio.Desc, offs []packetio.Offload) (int, error) {
	if len(offs) != len(descs) {
		return 0, fmt.Errorf("%w: %d descriptors but %d offloads",
			packetio.ErrBadLength, len(descs), len(offs))
	}
	n, err := t.transmitShared(descs, offs)
	if failed := t.state(); failed != nil {
		// Also if the driver took them all, and freed more than fits.
		err = failed
	}
	return n, err
}

// applyOffload writes what one packetio.Offload means for this mbuf, or reports
// why it cannot be honoured.
//
// The translation is between two vocabularies. packetio speaks virtio-net,
// where a checksum is "start here, write two bytes at this offset" and headers
// are one HdrLen; a NIC wants the header lengths broken out, l2 from l3 from
// l4, and a flag saying which protocol it is looking at. Only the packet itself
// can settle that split, so the headers are parsed and the caller's own numbers
// are checked against them rather than trusted: a CsumStart that disagrees with
// the packet is a caller bug that would otherwise reach the wire as a checksum
// written over payload.
func (t *Tx) applyOffload(m int, o packetio.Offload, packet []byte) error {
	if o.Flags == 0 && o.GSOType == packetio.OffloadGSONone {
		return nil // an ordinary frame
	}
	h, ok := mbuf.Parse(packet)
	if !ok {
		return fmt.Errorf("%w: offload asked for a packet whose headers this backend "+
			"does not recognise", packetio.ErrBadLength)
	}
	if h.Proto == 0 {
		return fmt.Errorf("%w: offload asked for an IPv4 fragment", packetio.ErrBadLength)
	}
	hdrLen := h.L2Len + h.L3Len
	if o.Flags&packetio.OffloadNeedsCsum != 0 && int(o.CsumStart) != hdrLen {
		return fmt.Errorf("%w: CsumStart %d, but the packet's headers end at %d",
			packetio.ErrBadLength, o.CsumStart, hdrLen)
	}
	flags := mbuf.ChecksumFlags(h)
	if flags == 0 {
		return fmt.Errorf("%w: offload asked for a packet that is neither IPv4 nor IPv6",
			packetio.ErrBadLength)
	}
	l4Len, segSize := uint64(0), uint64(0)

	if o.Segmented() {
		if !t.cfg.TSO {
			return fmt.Errorf("%w: segmentation, which this device was not opened for "+
				"or does not offer", packetio.ErrUnsupported)
		}
		switch o.GSOType &^ packetio.OffloadGSOECN {
		case packetio.OffloadGSOTCPv4, packetio.OffloadGSOTCPv6:
			if h.Proto != mbuf.ProtoTCP {
				return fmt.Errorf("%w: TCP segmentation of a non-TCP packet",
					packetio.ErrBadLength)
			}
		default:
			// UDP segmentation is a separate device offload this backend does
			// not ask for, so it is refused rather than sent unsegmented.
			return fmt.Errorf("%w: segmentation type %d", packetio.ErrUnsupported, o.GSOType)
		}
		if o.GSOSize == 0 {
			return fmt.Errorf("%w: segmented but the segment size is zero", packetio.ErrBadLength)
		}
		if int(o.HdrLen) <= hdrLen || int(o.HdrLen) > len(packet) {
			return fmt.Errorf("%w: header length %d, with %d bytes of L2 and L3 in a "+
				"%d-byte packet", packetio.ErrBadLength, o.HdrLen, hdrLen, len(packet))
		}
		l4Len, segSize = uint64(int(o.HdrLen)-hdrLen), uint64(o.GSOSize)
		// A NIC segmenting TCP writes a fresh checksum into every segment it
		// makes, and DPDK requires the flags to say so whatever the caller
		// asked for. ChecksumFlags has already set them from the packet's own
		// headers, which is why only the segmentation bit is added here.
		flags |= mbuf.TxTCPSeg
	}

	mbuf.SetOlFlags(t.region, m, flags)
	mbuf.SetTxOffloadTSO(t.region, m, uint64(h.L2Len), uint64(h.L3Len), l4Len, segSize)
	return nil
}

// mayOffer is whether the driver may be given a batch. Everything that hands it one asks this
// directly before, when no code of the caller's can run any more.
//
// It looks at what the driver has freed. If that is more than it had, or in the checked build
// something it did not have, the queue ends here. After the batch the number might be a possible
// one, and a frame that was freed twice and is sent again looks like it has come back.
func (t *Tx) mayOffer() bool {
	if t.closed.Load() {
		return false
	}
	n := t.cfg.Returned.Len()
	if t.failed() {
		return false
	}
	if n > int(t.Stats.InFlight.Load()) {
		t.fail(errFreedMore)
		return false
	}
	return t.allLent(n)
}

// transmit offers the driver as many of descs as there is room for. sent is how many it
// took, and gone how many frames are not the caller's any more. The two differ only when
// the queue fails in this call.
func (t *Tx) transmit(descs []packetio.Desc, offs []packetio.Offload, room int) (sent, gone int, err error) {
	if t.closed.Load() {
		return 0, 0, packetio.ErrClosed
	}
	// A dead queue takes nothing more. Handing the driver frames after an
	// ownership violation would only grow the set of frames nobody can
	// account for, and the caller was promised a failed queue stays failed.
	if !t.mayOffer() {
		return 0, 0, t.Dead()
	}
	if len(descs) == 0 {
		return 0, 0, nil
	}
	n := min(len(descs), room)
	if n == 0 {
		t.Stats.RingFull.Add(1)
		return 0, 0, nil
	}
	if n > len(t.mbufs) {
		n = len(t.mbufs)
	}

	if offs == nil && !t.cfg.Checksums && t.cfg.Sender != nil && !t.inGo(n) {
		// A copy, because what goes into C has to be on the heap: without it
		// every caller with a batch on its stack would allocate.
		copy(t.batch, descs[:n])
		valid, sent, bytes, fault := t.cfg.Sender.SendDescs(t.batch[:n], t.mbufs[:n], int(t.Stats.InFlight.Load()))
		if fault != 0 {
			return t.brokenDescs(fault, descs, sent, valid), valid, t.state()
		}
		var refused error
		if valid < n {
			refused = t.badDesc(valid, descs[valid])
		}
		return t.recordBurst(descs, valid, sent, bytes, refused)
	}

	built, bytes := 0, uint64(0)
	var refused error
	for i := 0; i < n; i++ {
		d := descs[i]
		if !t.descOK(d) {
			// Refuse the first bad descriptor and send the prefix before it,
			// so a short return with a free ring points at the offender.
			refused = t.badDesc(i, d)
			break
		}
		frame := t.frameOf(d.Addr)
		m := int(frame) + t.l.ObjHeader
		mbuf.PrepareTx(t.region, m, t.cfg.PoolVA,
			uint16(d.Addr-frame-t.bufStart), d.Len)

		if offs != nil {
			if err := t.applyOffload(m, offs[i], t.region[d.Addr:d.Addr+uint64(d.Len)]); err != nil {
				t.Stats.BadOffload.Add(1)
				refused = fmt.Errorf("descriptor %d: %w", i, err)
				break
			}
		} else if t.cfg.Checksums {
			// Best effort by design: see Transmit. Parsing costs a handful of
			// loads over the first two cache lines of the packet, which are
			// already warm because the caller just wrote them.
			if h, ok := mbuf.Parse(t.region[d.Addr : d.Addr+uint64(d.Len)]); ok {
				mbuf.SetOlFlags(t.region, m, mbuf.ChecksumFlags(h))
				mbuf.SetTxOffload(t.region, m, uint64(h.L2Len), uint64(h.L3Len))
			}
		}

		t.mbufs[built] = t.cfg.RegionVA + uint64(m)
		built++
		bytes += uint64(d.Len)
	}
	if built == 0 {
		return 0, 0, refused
	}

	sent, fault := t.offer(descs, t.mbufs[:built])
	if fault == 0 {
		fault = t.fault(descs, sent, built)
	}
	if fault != 0 {
		return t.brokenDescs(fault, descs, sent, built), built, t.state()
	}
	for i := sent; i < built; i++ {
		bytes -= uint64(descs[i].Len)
	}
	return t.recordBurst(descs, built, sent, bytes, refused)
}

// offer has the driver take the first of mbufs, which are those of descs, in several calls if
// it cannot be offered all in one, and returns how many it took. Between two calls it looks at
// the returned ring for the same reason as mayOffer. pio_tx_offer in burst.c is the same, only
// that it cannot look at which frames have come back: see inGo.
func (t *Tx) offer(descs []packetio.Desc, mbufs []uint64) (sent int, fault count.Fault) {
	most := t.cfg.Most
	if most <= 0 {
		most = len(mbufs)
	}
	for {
		want := min(len(mbufs)-sent, most)
		n := t.cfg.PMD.TxBurst(mbufs[sent : sent+want])
		if n < 0 || n > want {
			return sent, count.TooMany
		}
		sent += n
		if n < want || sent == len(mbufs) {
			return sent, 0
		}
		if t.excess(sent) || !t.lentSoFar(descs, sent) {
			return sent, count.Excess
		}
	}
}

// fault looks at a burst of built packets that the driver says it took sent of. No frame
// that is offered is in the returned ring, unless the driver put it there in this burst, or
// has freed it twice. burst.c looks for the same faults in the batches C sends, and says why.
// It only searches what came into the ring during the burst, and this the whole ring. Change both:
// TestDriverThatDoesNotKeepToAPrefix and those after it have both send.
func (t *Tx) fault(descs []packetio.Desc, sent, built int) count.Fault {
	if sent == built {
		return 0
	}
	for i := sent; i < built; i++ {
		if t.mbufs[i] != t.mbufVA+t.frameOf(descs[i].Addr) {
			return count.Mixed
		}
	}
	if t.excess(sent) {
		return count.Excess
	}
	a, b := t.cfg.Returned.front(t.cfg.Returned.Len())
	if slices.Contains(a, t.mbufs[sent]) || slices.Contains(b, t.mbufs[sent]) {
		return count.Freed
	}
	return 0
}

// excess is whether more frames wait in the returned ring than can, after a burst that is
// not counted yet and of which the driver took sent. If so it has freed one twice, or one
// that it did not have, and so it has if some did not even fit. That a number is right does
// not mean that the frames are.
func (t *Tx) excess(sent int) bool {
	return t.cfg.Returned.Len() > int(t.Stats.InFlight.Load())+sent || t.cfg.Returned.Overflowed()
}

// broken ends the queue after a burst in which the driver broke the rules, and counts it.
// Which of the n frames the driver still has can only be guessed, so all stay in flight and
// none is used again. sent is what the driver says, and length that of a packet.
//
// To add a fault, name it in count.Fault and as PIO_TX_ in burst.h, have burst.go compare
// the two, look for it in burst.c and in fault above, and say here what it is.
//
// It returns how many packets are known to be sent. Of those in a call that rearranged them,
// or after which too much was freed, that is none: which ones the driver took is not certain,
// and after the second fault not everybody can look. It took all of the calls before.
func (t *Tx) broken(why count.Fault, sent, n int, length func(i int) uint32) int {
	before := 0
	if t.cfg.Most > 0 {
		before = sent - sent%t.cfg.Most
	}
	switch why {
	case count.Mixed:
		t.fail(fmt.Errorf("the driver took packets out of the middle of a batch of %d", n))
		sent = before
	case count.Freed:
		t.fail(fmt.Errorf("the driver freed a packet of a batch of %d that it says it did not take", n))
	case count.Excess:
		if !t.failed() { // an overflow of the returned ring says more
			t.fail(errFreedMore)
		}
		sent = before
	case count.TooMany:
		offered := n - sent // sent is what the calls before took
		if t.cfg.Most > 0 {
			offered = min(offered, t.cfg.Most)
		}
		t.fail(fmt.Errorf("the driver says it took more packets than the %d it was offered", offered))
		if sent > n {
			sent = 0
		}
	default:
		t.fail(fmt.Errorf("a batch of %d ended with fault %d, which is a bug in packetio", n, why))
		sent = 0
	}
	bytes := uint64(0)
	for i := range sent {
		bytes += uint64(length(i))
	}
	t.Stats.InFlight.Add(int64(n))
	if sent > 0 {
		t.Stats.Packets.Add(uint64(sent))
		t.Stats.Bytes.Add(bytes)
		t.Stats.Batches.Add(t.calls(sent))
	}
	return sent
}

// calls is in how many calls the driver took sent packets: all but the last of them whole.
func (t *Tx) calls(sent int) uint64 {
	if most := t.cfg.Most; most > 0 && sent > most {
		return uint64((sent + most - 1) / most)
	}
	return 1
}

// brokenDescs is broken for a batch of descriptors.
func (t *Tx) brokenDescs(why count.Fault, descs []packetio.Desc, sent, n int) int {
	return t.broken(why, sent, n, func(i int) uint32 { return descs[i].Len })
}

// badDesc counts a descriptor that names no packet and says which it was.
func (t *Tx) badDesc(i int, d packetio.Desc) error {
	t.Stats.BadDesc.Add(1)
	return fmt.Errorf("%w: descriptor %d names %d bytes at offset %d, which is "+
		"not inside one frame's packet area", packetio.ErrBadLength, i, d.Len, d.Addr)
}

// recordBurst counts a burst that offered the driver the first built packets of descs, of
// which it took sent, and is what transmit returns.
func (t *Tx) recordBurst(descs []packetio.Desc, built, sent int, bytes uint64, refused error) (_, gone int, err error) {
	if built == 0 {
		return 0, 0, refused
	}
	if sent > 0 {
		t.lendDescs(descs, sent)
		t.Stats.InFlight.Add(int64(sent))
		t.Stats.Packets.Add(uint64(sent))
		t.Stats.Bytes.Add(bytes)
		t.Stats.Batches.Add(t.calls(sent))
	}
	if gone = t.gone(sent, built); gone != sent {
		return sent, gone, t.state()
	}
	if sent == 0 {
		t.Stats.RingFull.Add(1)
	}
	// The refusal is only the caller's business if everything before it was
	// taken: otherwise the short return already says where to look again.
	if sent < built {
		refused = nil
	}
	return sent, sent, refused
}

// NumFreeSlots is how many more frames Transmit will offer to the driver.
//
// Frames held for Reclaim count as well as those the driver has. The ring may
// have room, but a caller who never asks for the frames back would otherwise
// send until every other queue had none left.
//
// There is room for one when the driver has as many as the ring is deep. Some
// drivers free what is finished only when they are given a packet and need the
// room, so a queue that offered nothing would never send again. The driver takes
// the packet or refuses it. Once it has taken it there is one frame more than
// the depth to account for, and no room for another until some come back.
func (t *Tx) NumFreeSlots() int {
	if t.closed.Load() || t.failed() {
		return 0
	}
	return t.freeSlots(0)
}

// freeSlots is NumFreeSlots when freed more frames have come back than are counted.
func (t *Tx) freeSlots(freed int) int {
	n := t.cfg.Depth - int(t.Stats.InFlight.Load()) + freed - t.held.Len()
	if n > 0 {
		return n
	}
	if n == 0 && t.held.Len() == 0 && t.cfg.Returned.Len() == 0 {
		return 1
	}
	return 0
}

// roomForOwn is how many frames SendFunc may offer to the driver.
//
// It is not the room that is left as far as this queue knows. Many drivers free
// what is finished only at the start of a burst, and a batch cut to what was free
// before it needs a second one for the rest. So the driver is offered all of it,
// and says itself how much it takes.
//
// Frames kept for Reclaim are another matter. While there are any NumFreeSlots
// counts, as it does for Transmit.
//
// Twice the depth may be out: what the driver had and has just freed, and what it
// took. The returned ring has room for that and no more, so it is a limit whatever
// the driver does.
//
// freed is how many frames have come back that are not counted yet.
func (t *Tx) roomForOwn(freed int) int {
	if t.held.Len() > 0 {
		return t.freeSlots(freed)
	}
	return min(t.cfg.Depth, 2*t.cfg.Depth-int(t.Stats.InFlight.Load())+freed)
}

// roomToBuild is how many packets SendFunc and TransmitFrom make ready at most. That is roomForOwn until the
// driver has refused some. On a ring that stays full most of a batch would be built
// for nothing, so then it is the room this queue knows of.
//
// That alone would leave a driver that frees only for the packets it is offered
// with one packet a call for ever. So they also try with one, two, four and
// so on, until the driver refuses again or the depth is reached.
func (t *Tx) roomToBuild(freed int) int {
	room := t.roomForOwn(freed)
	if t.probe > 0 {
		room = min(room, max(t.probe, t.freeSlots(freed)))
	}
	return room
}

// took notes how many of the packets SendFunc offered the driver took, for roomToBuild.
//
// After a refusal probe starts again at one packet, and doubles with every batch that is
// taken whole. But if the driver took no more than the room this queue knew of, offering
// more was no use. Then probe first stays at one for a while, which is longer each time
// that happens: 1, 3, 7 and so on, up to 63 batches.
func (t *Tx) took(sent, offered int) {
	switch {
	case sent < offered:
		if t.NumInFlight() > t.cfg.Depth {
			t.pause = 0
		} else if sent > 0 {
			t.pause = min(2*t.pause+1, 63)
		}
		t.probe, t.wait = 1, t.pause
	case t.probe == 0:
	case t.wait > 0:
		t.wait--
	default:
		if t.probe *= 2; t.probe >= t.cfg.Depth {
			t.probe, t.pause = 0, 0
		}
	}
}

// NumInFlight is how many frames were sent and have not been handed back:
// those the driver has, and those held for Reclaim.
func (t *Tx) NumInFlight() int { return int(t.Stats.InFlight.Load() + t.heldN.Load()) }

// NumHeld is how many finished frames of other queues wait for Reclaim.
func (t *Tx) NumHeld() int { return int(t.heldN.Load()) }

// NumCompleted is how many finished frames Complete would deal with right now,
// without asking the driver for more. It has already dealt with those it holds.
// Once the queue is closed the ring they come back on may be gone, and once it has failed
// nothing is taken out of that ring any more.
func (t *Tx) NumCompleted() int {
	if t.closed.Load() {
		return 0
	}
	n := t.cfg.Returned.Len()
	if t.failed() {
		return 0
	}
	if n > int(t.Stats.InFlight.Load()) {
		// As in ready, and now: once more frames are sent, the number is possible again.
		t.fail(errFreedMore)
		return 0
	}
	return n
}

// Join tells queues that one TxQueue drives about each other. A batch is dealt
// to one of them after the other, so a frame may be sent by a queue it does not
// come from: when the caller sends again what was not taken, or allocates twice
// before sending. Complete then returns it to the queue it came from. They must
// all have the same owner. When one fails after another, it says why the first one did: the
// error of the TxQueue does not change.
func Join(qs []*Tx) {
	if len(qs) < 2 {
		return
	}
	first := new(atomic.Pointer[error])
	for _, t := range qs {
		t.joined, t.first = qs, first
	}
}

// home is the queue a frame belongs to: this one, or one of those joined to it.
// It is nil for a frame of any other queue.
func (t *Tx) home(frame uint64) *Tx {
	if t.pool.Owns(frame) {
		return t
	}
	for _, q := range t.joined {
		if q.pool.Owns(frame) {
			return q
		}
	}
	return nil
}

// Complete deals with up to max frames the driver has finished with, and
// reports how many there were.
//
// A frame goes back to the free list it came from. One that belongs to another
// queue is held for Reclaim: that queue may be driven by another goroutine, so
// its free list is not for this one to touch.
//
// Once the queue has failed there are no more. The driver frees frames that it does not
// have, or some twice, so what it says is free may be in use. All that is out stays out
// until the device is closed, frames of receive queues too.
func (t *Tx) Complete(max int) int {
	n := t.ready(max)
	if n == 0 {
		return 0
	}
	// Mostly they are all this queue's own, and none that Reclaim would give the
	// caller. Then they go from one list to the other as they are.
	if vas, more := t.cfg.Returned.front(n); len(more) == 0 && t.pool.PushAll(vas, t.mbufVA) {
		t.cfg.Returned.drop(n)
		t.completed(n)
		return n
	}
	frames := t.collect(n)
	for _, frame := range frames {
		if q := t.home(frame); q != nil {
			q.pool.Push(frame)
		} else {
			t.hold(frame)
		}
	}
	t.heldN.Store(int64(t.held.Len()))
	return len(frames)
}

func (t *Tx) hold(frame uint64) {
	if !t.held.Push(frame) {
		// More frames came back than were sent.
		t.fail(errFreedMore)
	}
}

// Reclaim hands finished frames to the caller instead: those held for it, and
// then up to max in all from the driver. It returns out with them appended, and
// how many frames it dealt with.
//
// This is what a forwarder uses. The frame came from a receive queue's pool, and
// only the caller knows which and may touch it. Frames the caller allocated here
// it gets back too. Those SendFunc sent it never had, so they go to the free
// list, and max counts them like any other.
//
// Once the queue has failed there are only those held before: see Complete.
func (t *Tx) Reclaim(max int, out []packetio.Desc) ([]packetio.Desc, int) {
	if t.closed.Load() || max <= 0 {
		return out, 0
	}
	// The oldest first, or a queue that sends without a pause would keep the
	// frames of another from ever coming back.
	n := min(max, t.held.Len())
	if n > 0 {
		for i := 0; i < n; i++ {
			out = append(out, packetio.Desc{Addr: t.held.Pop() + t.dataStart})
		}
		t.heldN.Store(int64(t.held.Len()))
	}
	frames := t.finished(max - n)
	// SendFunc only sends a ring's own frames on that ring, so there is nobody
	// else to ask about.
	mixed := t.pool.TellsApart()
	for _, frame := range frames {
		if mixed && t.pool.Owns(frame) && !t.pool.Lent(frame) {
			t.pool.Push(frame)
			continue
		}
		out = append(out, packetio.Desc{Addr: frame + t.dataStart})
	}
	return out, n + len(frames)
}

// ready is how many frames, up to max, the driver has freed. It asks the driver
// once if there are none and something is outstanding.
//
// The ask is the whole reason this is not a simple drain. A PMD only looks at
// its completions inside a transmit burst, so a queue that has just sent its
// last batch and stopped would wait forever for frames the hardware finished
// with microseconds ago. One call fixes that, and it happens only when the
// queue is otherwise idle -- a busy queue always finds the previous burst's
// completions already waiting and never pays for it.
//
// What waits is counted also when max is zero. The driver may have freed something although
// nothing is out.
func (t *Tx) ready(max int) int {
	if t.closed.Load() {
		return 0
	}
	n := t.cfg.Returned.Len()
	if n == 0 && max > 0 && t.Stats.InFlight.Load() > 0 && t.dead.Load() == nil {
		if t.cfg.PMD.Poke(int(t.Stats.InFlight.Load())) {
			t.Stats.Pokes.Add(1)
		}
		n = t.cfg.Returned.Len()
	}
	if t.failed() {
		return 0
	}
	if n > int(t.Stats.InFlight.Load()) {
		// It freed one twice, or two of its threads did so at once and left the
		// ring in disorder. Either way the ring no longer says what is free.
		t.fail(errFreedMore)
		return 0
	}
	if !t.allLent(n) || max <= 0 {
		return 0
	}
	return min(n, max)
}

var errFreedMore = errors.New("the driver freed more frames than it was given" + orTwoUsers)

// orTwoUsers ends what is said about a driver that seems to break the rules, because the
// numbers and the addresses are as wrong after a queue was used in a way it does not allow.
const orTwoUsers = ", or two goroutines used the queue at once"

// completed counts frames that came back from the driver.
func (t *Tx) completed(n int) {
	t.Stats.InFlight.Add(-int64(n))
	t.Stats.Completed.Add(uint64(n))
}

// finished takes up to max frames the driver has freed off the returned ring. The
// slice is reused by the next call.
func (t *Tx) finished(max int) []uint64 {
	n := t.ready(max)
	if n == 0 {
		return nil
	}
	return t.collect(n)
}

// collect takes the n mbufs that have waited longest out of the returned ring, counts them,
// and returns the frames they are in. If one of them cannot be, it takes none and the queue
// fails. The slice is reused by the next call.
func (t *Tx) collect(n int) []uint64 {
	frames := t.addrs[:0]
	a, b := t.cfg.Returned.front(n)
	for _, vas := range [2][]uint64{a, b} {
		for _, va := range vas {
			off, ok := t.offsetOfVA(va)
			frame := t.frameOf(uint64(off))
			if !ok || uint64(off) != frame+uint64(t.l.ObjHeader) || !t.shared && !t.pool.Owns(frame) {
				// Not the mbuf of any frame, or that of another queue's although this
				// one has only sent its own. Pushing it, or the frame it is in, would
				// corrupt the free list, and the frame it displaced can never be
				// found again. So the queue is dead, not merely short a counter.
				t.notSent(va)
				return nil
			}
			frames = append(frames, frame)
		}
	}
	t.addrs = frames
	t.setFrontLent(n, false)
	t.cfg.Returned.drop(n)
	t.completed(n)
	return frames
}

// waitingOwn ends the queue unless the n mbufs that wait in the returned ring are those of
// its own frames.
func (t *Tx) waitingOwn() {
	a, b := t.cfg.Returned.front(t.cfg.Returned.Len())
	for _, vas := range [2][]uint64{a, b} {
		for _, va := range vas {
			if _, ok := t.ownFrame(va); !ok {
				t.notSent(va)
				return
			}
		}
	}
}

func (t *Tx) notSent(va uint64) {
	t.Stats.Foreign.Add(1)
	t.fail(fmt.Errorf("the driver freed address %#x, which is no buffer that this queue sent%s", va, orTwoUsers))
}

// SendFunc is the whole transmit cycle in one call: take back what the driver
// has finished with, have build write up to count packets, and send them. build
// gets the packet area of a frame and returns the length of what it wrote, or
// zero to end the batch there. The result is how many packets the driver took.
//
// The frames are this queue's own and nobody else sees them, so none of what
// Transmit has to check about a caller's descriptor is in question here.
//
// The error is ErrQueueFailed once the queue has failed. If that was in this call, the
// packets before it that are known to be sent count all the same.
//
// A packet the driver does not take is gone: its frame goes back to the free list,
// and build has to write it again.
func (t *Tx) SendFunc(count int, build func(i int, frame []byte) int) (int, error) {
	if t.closed.Load() {
		return 0, packetio.ErrClosed
	}
	if t.cfg.Framer == nil || t.cfg.Checksums || t.inGo(count) {
		return t.sendFuncDescs(count, build)
	}
	// Counted before build runs, which may ask how much room there is.
	t.Complete(t.NumInFlight())

	// Taken out while build runs, which may use the queue for something else,
	// or even send with it.
	work := t.work
	t.work = nil
	if work == nil {
		work = newSendWork(t.cfg.Depth)
	}
	frames := t.takeFrames(count, work.frames[:0])
	built, bad := t.buildFrames(frames, work.lens, build)

	sent, gone := 0, 0
	// build may have sent something itself. So the queue looks, whatever build returned, and
	// there may be less room.
	if t.mayOffer() && bad == 0 && built > 0 {
		if offer := min(built, t.roomForOwn(0)); offer > 0 {
			n, fault := t.cfg.Framer.SendFrames(frames[:offer], work.lens[:offer], work.mbufs[:offer], &t.Stats.Tx)
			sent = n
			if fault != 0 {
				gone = offer
				sent = t.broken(fault, sent, offer, func(i int) uint32 { return work.lens[i] })
			} else {
				t.lend(frames, sent)
				gone = t.gone(sent, offer)
			}
			t.took(sent, offer)
		}
		if gone == 0 {
			t.Stats.RingFull.Add(1)
		}
	}
	for _, frame := range frames[gone:] {
		t.pool.Push(frame)
	}
	t.work = work
	if bad != 0 {
		return 0, fmt.Errorf("%w: %d bytes into a %d-byte frame", packetio.ErrBadLength, bad, t.bufLen-uint64(t.l.Headroom))
	}
	return sent, t.state()
}

// sendWork is what one SendFunc or TransmitFrom works with, for a batch as large as the
// ring.
type sendWork struct {
	frames []uint64 // where each frame starts
	lens   []uint32 // of the packet in it
	mbufs  []uint64 // for C
}

func newSendWork(depth int) *sendWork {
	return &sendWork{make([]uint64, 0, depth), make([]uint32, depth), make([]uint64, depth)}
}

// buildFrames has build fill the frames, and keeps how long each packet is. It
// returns how many there are, and the length that does not fit, or zero.
//
// It does nothing else and is on its own because the compiler has to put away
// and fetch back everything that is alive across the call of build.
func (t *Tx) buildFrames(frames []uint64, lens []uint32, build func(i int, frame []byte) int) (built, bad int) {
	lens = lens[:len(frames)]
	room := t.bufLen - uint64(t.l.Headroom)
	for i, frame := range frames {
		at := frame + t.dataStart
		n := build(i, t.region[at:at+room:at+room])
		// Zero wraps to the largest number, so this takes both the normal end of
		// a batch, where bad is 0, and a length that does not fit.
		if uint64(n)-1 >= room {
			return i, n
		}
		lens[i] = uint32(n)
	}
	return len(frames), 0
}

// takeFrames is what SendFunc allocates, without descriptors.
func (t *Tx) takeFrames(count int, dst []uint64) []uint64 {
	if count <= 0 || t.failed() {
		return nil
	}
	slots, free := t.roomToBuild(0), t.pool.Len()
	switch {
	case slots == 0:
		t.Stats.RingFull.Add(1)
		return nil
	case free == 0:
		t.Stats.PoolEmpty.Add(1)
		return nil
	}
	return t.pool.PopOwn(min(count, slots, free), dst)
}

// sendFuncDescs is SendFunc by way of descriptors.
func (t *Tx) sendFuncDescs(count int, build func(i int, frame []byte) int) (int, error) {
	t.Complete(t.NumInFlight())
	// Taken out while build runs, as in SendFunc.
	own := t.own
	t.own = nil
	descs := t.alloc(count, t.roomToBuild(0), (*pool.Frames).PopOwn, &own)
	defer func() { t.own = own }()
	built := 0
	for i := range descs {
		end := t.frameOf(descs[i].Addr) + t.bufStart + t.bufLen
		frame := t.region[descs[i].Addr:end:end]
		n := build(i, frame)
		if n == 0 {
			break // nothing more to send: the batch ends here
		}
		if n < 0 || n > len(frame) {
			t.mayOffer() // as in SendFunc
			t.Free(descs)
			return 0, fmt.Errorf("%w: %d bytes into a %d-byte frame", packetio.ErrBadLength, n, len(frame))
		}
		descs[i].Len = uint32(n)
		built++
	}
	offer := min(built, t.roomForOwn(0))
	sent, gone, _ := t.transmit(descs[:built], nil, offer)
	if offer > 0 {
		t.took(sent, offer)
	}
	t.Free(descs[gone:])
	return sent, t.state()
}

// Look ends the queue if the driver has freed more than it had, as every call that sends does
// first.
func (t *Tx) Look() { t.mayOffer() }

// Free returns this queue's frames to the free list without transmitting them. A
// frame of another queue is refused and counted.
func (t *Tx) Free(descs []packetio.Desc) {
	for _, d := range descs {
		t.pool.Push(t.frameOf(d.Addr))
	}
}

// ----------------------------------------------------------------- receive

// RxStats counts what a receive queue has done. Atomic for the same reason
// as TxStats: read by a monitoring goroutine, added to once per batch.
type RxStats struct {
	Packets   atomic.Uint64
	Bytes     atomic.Uint64
	Filled    atomic.Uint64
	Batches   atomic.Uint64
	PoolEmpty atomic.Uint64
	Chained   atomic.Uint64 // packets spanning several mbufs, which this backend refuses
	BadLen    atomic.Uint64 // lengths the driver reported that do not fit their frame
	Foreign   atomic.Uint64 // buffers that are not this queue's, or have other memory attached
	TooLong   atomic.Uint64 // for the caller's memory, and dropped
}

// Rx is one receive queue.
type Rx struct {
	base
	outstanding atomic.Int64
	apart       []packetio.Desc // for ReceiveApart
	Stats       RxStats
}

// NewRx builds a receive queue over one slice of the region.
func NewRx(cfg Config) (*Rx, error) {
	if cfg.Supply == nil {
		return nil, fmt.Errorf("dpdk: a receive queue with no supply ring")
	}
	q := &Rx{}
	if err := initBase(&q.base, cfg); err != nil {
		return nil, err
	}
	q.apart = make([]packetio.Desc, 0, cap(q.descs))
	return q, nil
}

// Fill makes up to n frames available for the driver to receive into and
// reports how many it made available.
//
// This is where the DPDK receive model differs from every other backend's, and
// the difference is worth stating: nothing is posted to a ring here. The driver
// takes buffers from the supply when it wants them, in bulks it chooses, and a
// bulk it cannot satisfy in full is one it does not take at all. So a receiver
// should keep the supply comfortably full rather than topping it up a frame at
// a time.
//
// What the driver has given back unused goes to it again, on top of n and not counted
// beyond it. The caller cannot know of those, and if they became free a little at a time
// they would all end up here, where a caller who only waits never fetches them.
func (q *Rx) Fill(n int) int {
	if q.closed.Load() || q.failed() {
		return 0
	}
	if q.cfg.Returned.Len() != 0 {
		return q.fillAgain(n)
	}
	if n <= 0 {
		return 0
	}
	if have := q.pool.Len(); n > have {
		if have == 0 {
			q.Stats.PoolEmpty.Add(1)
			return 0
		}
		n = have
	}
	return q.post(n)
}

// fillAgain is Fill when the driver has given back buffers.
func (q *Rx) fillAgain(n int) int {
	free, n := q.pool.Len(), max(n, 0)
	again := q.DrainReturned()
	if q.failed() {
		return 0
	}
	return min(n, q.post(min(n, free)+again))
}

// post gives the driver n frames, which are free, or as many as the supply takes.
func (q *Rx) post(n int) int {
	if q.cfg.SupplyResets {
		return q.fillPlain(n)
	}
	// What follows is the reference in Go for what the mempool does on a device.
	//
	// Deliberately not clamped against the supply's room here. The ring is the
	// one authority on what it will take, and duplicating that test above it
	// made the path below -- giving back what it refused -- unreachable, which
	// is to say untestable. Asking for more than fits costs a few pool pushes
	// and only happens when a caller ignores NumFreeFillSlots.
	q.addrs = q.pool.Pop(n, q.addrs[:0])
	q.mbufs = q.mbufs[:0]
	for _, frame := range q.addrs {
		m := int(frame) + q.l.ObjHeader
		mbuf.ResetRx(q.region, m, uint16(q.l.Headroom), q.cfg.PoolVA)
		q.mbufs = append(q.mbufs, q.cfg.RegionVA+uint64(m))
	}
	posted := q.cfg.Supply.Push(q.mbufs)
	// Anything the supply would not take goes straight back, rather than being
	// held by nobody.
	for _, frame := range q.addrs[posted:] {
		q.pool.Push(frame)
	}
	q.outstanding.Add(int64(posted))
	q.Stats.Filled.Add(uint64(posted))
	return posted
}

// fillPlain is Fill where the mbufs are made ready as the driver takes them. n
// frames are free.
func (q *Rx) fillPlain(n int) int {
	n = min(n, q.cfg.Supply.Room())
	bias := q.mbufVA
	frames := q.pool.Take(n)
	if len(frames) != n {
		q.fail(errTwoUsers)
		return 0
	}
	first, second := q.cfg.Supply.back(n) // the second is empty unless the ring wraps
	for i, frame := range frames[:len(first)] {
		first[i] = frame + bias
	}
	for i, frame := range frames[len(first):] {
		second[i] = frame + bias
	}
	q.cfg.Supply.add(n)
	q.outstanding.Add(int64(n))
	q.Stats.Filled.Add(uint64(n))
	return n
}

// NumFreeFillSlots is how many more frames the supply will accept. A failed queue takes none.
func (q *Rx) NumFreeFillSlots() int {
	if q.closed.Load() || q.failed() {
		return 0
	}
	room := q.cfg.Supply.Room()
	if have := q.pool.Len(); room > have {
		return have
	}
	return room
}

// NumOutstanding is how many frames the driver currently holds.
func (q *Rx) NumOutstanding() int { return int(q.outstanding.Load()) }

// Receive takes up to max received packets. The frames belong to the caller
// until Recycle.
//
// A packet spanning more than one mbuf is refused rather than delivered: this
// backend keeps the MTU inside one frame precisely so that cannot happen, and a
// chained packet would mean the queue was configured differently from what this
// code assumes. Its frames go straight back: to the free list, and to the driver
// if the call has no other packet.
func (q *Rx) Receive(max int) []packetio.Desc {
	if q.closed.Load() || max <= 0 || q.failed() {
		return nil
	}
	max = wholeGroups(min(max, len(q.burst)))
	// What is left for the loop below: every mbuf, or with a Receiver those that
	// C would not describe. C has moved them to the front of q.burst.
	var left []uint64
	bytes, taken := uint64(0), 0
	q.descs = q.descs[:0]
	if q.cfg.Receiver != nil {
		n, refused, b, tooMany := q.cfg.Receiver.RecvDescs(q.descs[:max], q.burst[:max])
		q.descs, taken, bytes, left = q.descs[:n], n, b, q.burst[:refused]
		if n == 0 && refused == 0 {
			if tooMany {
				q.gaveTooMany()
			}
			q.giveBack(0)
			return nil
		}
	} else {
		got := q.cfg.PMD.RxBurst(q.burst[:max])
		if got < 0 || got > max {
			q.gaveTooMany()
		}
		if got <= 0 || got > max {
			q.giveBack(0)
			return nil
		}
		left = q.burst[:got]
	}
	if !q.enough(taken, left) {
		q.descs = q.descs[:0]
		return nil
	}
	for _, va := range left {
		d, frames, ok := q.describe(va)
		taken += frames
		if ok {
			q.descs = append(q.descs, d)
			bytes += uint64(d.Len)
		}
	}
	if taken > 0 {
		q.outstanding.Add(-int64(taken))
	}
	if len(q.descs) > 0 {
		// Counted after the filtering, not before: a burst whose every mbuf
		// was refused delivered no packets, and a batch that delivered none
		// would make packets-per-batch smaller than it really is -- and can
		// make batches exceed packets, which the contract forbids. Packets
		// and bytes were summed locally in the loop for the same reason the
		// batch is: one atomic add per burst, not one per packet.
		q.Stats.Packets.Add(uint64(len(q.descs)))
		q.Stats.Bytes.Add(bytes)
		q.Stats.Batches.Add(1)
	} else {
		q.giveBack(taken)
	}
	return q.descs
}

// enough is whether the driver can have had all the buffers that it has just given, n and
// those in vas, and ends the queue if not. They then stay counted as its own, and nobody may
// touch one: it is not known which was too many. What is still in the supply, or waits to be
// taken back, it did not have. What is no buffer of this queue, or a chain that does not add
// up, is not counted: describe has a better error for that.
//
// The returned ring is read first. A driver on another thread can only make the number
// larger that way. pio_rx_budget in burst.c is the same.
func (q *Rx) enough(n int, vas []uint64) bool {
	for _, va := range vas {
		frame, ok := q.ownFrame(va)
		if !ok {
			continue
		}
		n++
		if mbuf.NbSegs(q.region, int(frame)+q.l.ObjHeader) != 1 {
			if segs, _, err := q.checkChain(va); err == nil {
				n += segs - 1
			}
		}
	}
	back := q.cfg.Returned.Len()
	if q.failed() {
		return false
	}
	if n > int(q.outstanding.Load())-back-q.cfg.Supply.Len() {
		q.fail(errGaveMore)
		return false
	}
	return true
}

var (
	errGaveMore = errors.New("the driver gave back more buffers than it had" + orTwoUsers)
	errTwoUsers = errors.New("its free buffers changed during a call, so two goroutines used it at once")
)

// gaveTooMany ends the queue. What the driver wrote cannot be trusted, so the frames stay
// counted as its own.
func (q *Rx) gaveTooMany() {
	q.fail(errors.New("the driver says it received more packets than it was asked for"))
}

// ReceiveApart is Receive for a caller who only looks what there is. The slice is
// another one, so what Receive returned stays as it is.
func (q *Rx) ReceiveApart(max int) []packetio.Desc {
	q.descs, q.apart = q.apart, q.descs
	got := q.Receive(max)
	q.descs, q.apart = q.apart, q.descs
	return got
}

// describe is the descriptor of a received packet, or false when the packet is
// refused, in which case its frames have gone back to the free list. frames is
// how many buffers the packet took from the driver.
//
// pio_rx_recv in burst.c does the same for a good packet and leaves the others
// to this. So in production only packets that C did not take come here. Change
// both: TestReceiveInCMatchesGo compares them.
func (q *Rx) describe(va uint64) (d packetio.Desc, frames int, ok bool) {
	frame, ok := q.ownFrame(va)
	if !ok {
		// A frame this queue gave the driver has been displaced and cannot be
		// recovered, so ownership is no longer provable.
		q.notOurs(va)
		return d, 0, false
	}
	m := int(frame) + q.l.ObjHeader
	dataOff, nbSegs, dataLen, flags := mbuf.RxRead(q.region, m)
	if flags&mbuf.Elsewhere != 0 || q.moved(m) {
		// The buffer behind the header is ours, but the packet is not in it. Giving
		// it back would not let go of the other memory, so it stays the driver's.
		q.Stats.Foreign.Add(1)
		q.fail(fmt.Errorf("the driver delivered a packet in %w", errElsewhere))
		return d, 0, false
	}
	if nbSegs != 1 || pool.Checked() && mbuf.Next(q.region, m) != 0 {
		q.Stats.Chained.Add(1)
		return d, q.giveBackChain(va), false
	}
	d = packetio.Desc{
		Addr: frame + q.bufStart + uint64(dataOff),
		Len:  uint32(dataLen),
	}
	// A length the driver reports that does not fit the frame means the
	// queue and this code disagree about the buffer size. Believing it
	// would hand the caller a descriptor running past its frame, and on a
	// forwarding path straight back to a transmit queue as an instruction
	// to put the neighbouring frames on the wire.
	//
	// Measured in the buffer the driver delivered, not in whichever frame
	// the address is in: an offset wild enough to reach another frame's
	// buffer names a packet somebody else owns.
	if within := uint64(dataOff); within >= q.bufLen || uint64(dataLen)-1 >= q.bufLen-within {
		q.Stats.BadLen.Add(1)
		q.pool.Push(frame)
		return d, 1, false
	}
	if flags&mbuf.RxIPChecksumMask == mbuf.RxIPChecksumGood {
		d.Options |= packetio.OptL3ChecksumOK
		if flags&mbuf.RxL4ChecksumMask == mbuf.RxL4ChecksumGood {
			d.Options |= packetio.OptChecksumOK
		}
	}
	return d, 1, true
}

// moved is whether the mbuf at m has another buffer than the one behind it.
func (q *Rx) moved(m int) bool {
	return mbuf.BufAddr(q.region, m) != q.cfg.RegionVA+uint64(m+q.l.MbufSize)
}

var errElsewhere = errors.New("other memory than the buffer it was given (for example an external or indirect mbuf), which is not supported")

// giveBackChain returns every frame of a chained packet to the free list and
// reports how many there were. Each segment is a buffer this queue posted, so
// one that is not returned here is never seen again.
//
// The whole chain is checked before any of it is returned. One that does not
// add up says nothing certain about who owns its frames, so the queue fails and
// they stay counted as the driver's.
func (q *Rx) giveBackChain(head uint64) int {
	segs, foreign, err := q.checkChain(head)
	if foreign {
		q.Stats.Foreign.Add(1)
	}
	if err != nil {
		q.fail(fmt.Errorf("the driver delivered a chained packet %w", err))
		return 0
	}
	for va, n := head, 0; n < segs; n++ {
		m := int(va - q.cfg.RegionVA)
		va = mbuf.Next(q.region, m)
		q.pool.Push(q.frameOf(uint64(m)))
	}
	return segs
}

// checkChain reports how many segments a chained packet has, or why its frames
// cannot be returned; foreign is whether that is a buffer or memory that is not this queue's.
// Every address must be the mbuf of one of this queue's frames, with its data in it, and the
// chain must end exactly where its first segment says. A chain that does end never meets the
// same frame twice, so that is not looked for.
func (q *Rx) checkChain(head uint64) (segs int, foreign bool, err error) {
	for va, n := head, 0; ; n++ {
		frame, ok := q.ownFrame(va)
		off := int(frame) + q.l.ObjHeader
		if !ok || mbuf.Pool(q.region, off) != q.cfg.PoolVA {
			return 0, true, fmt.Errorf("with segment %d at address %#x, which is not one of this queue's buffers", n, va)
		}
		if mbuf.OlFlags(q.region, off)&mbuf.Elsewhere != 0 || q.moved(off) {
			return 0, true, fmt.Errorf("with segment %d in %w", n, errElsewhere)
		}
		if n == 0 {
			segs = int(mbuf.NbSegs(q.region, off))
			if segs < 1 || segs > q.cfg.Frames {
				return 0, false, fmt.Errorf("of %d segments, and the queue has %d buffers", segs, q.cfg.Frames)
			}
		}
		va = mbuf.Next(q.region, off)
		if last := n == segs-1; last != (va == 0) {
			return 0, false, fmt.Errorf("of %d segments, and segment %d has next %#x", segs, n, va)
		} else if last {
			return segs, false, nil
		}
	}
}

// Recycle returns received frames to the free list.
func (q *Rx) Recycle(descs []packetio.Desc) { q.pool.Recycle(descs) }

// DrainReturned takes back frames the driver freed on this queue's pool rather
// than delivering them, which is what happens to the buffers still in its ring
// when a port is stopped. It reports how many came back.
//
// If there are more of them than the driver can have had, or one is not this queue's, it
// takes none and the queue fails. It does not see a buffer that the driver did not have
// while enough others are out.
func (q *Rx) DrainReturned() int {
	n := q.cfg.Returned.Len()
	if n == 0 || q.failed() {
		return 0
	}
	if n > int(q.outstanding.Load())-q.cfg.Supply.Len() {
		q.fail(errGaveMore)
		return 0
	}
	frames := q.addrs[:0]
	a, b := q.cfg.Returned.front(n)
	for _, vas := range [2][]uint64{a, b} {
		for _, va := range vas {
			frame, ok := q.ownFrame(va)
			if !ok {
				q.notOurs(va)
				return 0
			}
			frames = append(frames, frame)
		}
	}
	q.addrs = frames
	q.cfg.Returned.drop(n)
	for _, frame := range frames {
		q.pool.Push(frame)
	}
	q.outstanding.Add(-int64(n))
	return n
}
