//go:build linux

package afpacket

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/internal/pool"
	"golang.org/x/sys/unix"
)

// RxQueue receives from one socket's TPACKET_V3 ring.
//
// The ring is the buffer the kernel fills, so unlike the other backends there
// is nothing to hand it in advance: Fill reports how many frames are free to
// copy into, and Receive copies out of the ring into them. That copy is not
// the expensive part of this backend, and removing it would mean handing
// callers pointers into a block the kernel wants back, which is a much worse
// trade.
//
// One goroutine per queue. Nothing here is synchronised except the wake
// channel, which exists so Close can be called from another one.
type RxQueue struct {
	region *region
	fd     int
	ring   rxRing
	pool   *pool.Frames

	// What the ring was set up with: whether a packet may be laid across
	// several frames, and whether a virtio header comes in front of each.
	chain bool
	vnet  bool

	// wake is an eventfd in the poll set. Closing the socket does not wake a
	// poll(2) already blocked on it, so without this a goroutine in Poll(-1)
	// could never be shut down.
	wake int

	// ringMu guards only the question "is the ring still mapped", so that
	// Close can unmap it while another goroutine sits in Poll. It is taken
	// once per Poll and once per wakeup, never per packet: Receive walks the
	// ring without it, and Receive is not safe to run during Close.
	// SocketEvents holds it to read the socket, which Close's caller closes
	// only after Close has taken it.
	ringMu sync.Mutex
	// closeMu makes Close whole: a second caller returns only after the first
	// has finished.
	closeMu sync.Mutex

	lens  []int
	cont  []bool
	descs []packetio.Desc
	offs  []packetio.Offload
	tss   []uint64
	addrs []uint64

	// The counters are atomics because Stats reads them from a monitoring
	// goroutine while the queue's own goroutine drives it -- and, for drops
	// and freeze, adds to them from whichever goroutine read the kernel's
	// destructive counters last. The owner adds once per batch.
	bytes   atomic.Uint64
	polls   atomic.Uint64
	batches atomic.Uint64
	empty   atomic.Uint64
	badCsum atomic.Uint64
	// drops accumulates PACKET_STATISTICS, whose read is destructive.
	drops  atomic.Uint64
	freeze atomic.Uint64
	// netDown counts the kernel's ENETDOWN reports: the interface went down
	// under the socket. See Poll.
	netDown atomic.Uint64

	closed atomic.Bool
}

func newRxQueue(r *region, fd int, rg rxRing, vnet, chain bool, firstFrame, frames int) (*RxQueue, error) {
	wake, err := unix.Eventfd(0, unix.EFD_CLOEXEC|unix.EFD_NONBLOCK)
	if err != nil {
		return nil, fmt.Errorf("afpacket: eventfd for the receive queue: %w", err)
	}
	return &RxQueue{
		region: r,
		fd:     fd,
		ring:   rg,
		vnet:   vnet,
		chain:  chain,
		wake:   wake,
		pool:   pool.New(firstFrame, frames, r.frameSize),
		lens:   make([]int, rxFramesPerBlock),
		descs:  make([]packetio.Desc, 0, rxFramesPerBlock),
		offs:   make([]packetio.Offload, rxFramesPerBlock),
		addrs:  make([]uint64, 0, 1),
	}, nil
}

// Region is the frame memory this queue receives into.
func (q *RxQueue) Region() packetio.Region { return q.region }

// frameHeadroom is where a packet starts within its frame -- received OR
// allocated: one cache line in, not zero. Two reasons, both measured. A
// forwarder that must prepend a longer link-layer header (a VLAN push) needs
// room before the packet, and a packet at offset zero has none. And on Zen,
// a transmit copy whose source and destination share a page offset (both
// frame stores and the kernel's skb slab are 2048-strided) serializes on
// 4 KiB-aliasing false dependencies -- measured at 933 versus 188 cycles for
// one 1500-byte packet -- and one line of offset moves the copy out of the
// window. Alloc takes the same offset as Receive, because a generated packet
// goes through the same sendmmsg as a forwarded one.
const frameHeadroom = 64

// Fill reports how many frames are free to receive into. The kernel owns the
// ring it fills, so there is nothing to post; this exists so that code written
// against the other backends works unchanged.
func (q *RxQueue) Fill(n int) int {
	if q.closed.Load() {
		return 0
	}
	return max(0, min(n, q.pool.Len()))
}

// Poll waits for packets and returns how many are ready.
//
// A negative timeout waits indefinitely, zero returns at once, and a positive
// one waits that long. It returns [packetio.ErrClosed] if the queue is closed
// while it waits.
func (q *RxQueue) Poll(timeout time.Duration) (int, error) {
	if q.closed.Load() {
		return 0, packetio.ErrClosed
	}
	q.polls.Add(1)
	if n := q.ready(); n > 0 {
		return n, nil
	}
	if timeout == 0 {
		return 0, nil
	}

	// poll(2) on an AF_PACKET socket reports more than the ring: it reflects
	// the socket's ordinary receive queue too, and it always reports error
	// conditions whether or not they were asked for. A wakeup is therefore not
	// evidence of a packet -- re-check the ring and go back to sleep if there
	// is nothing there, rather than returning 0 and inviting the caller into a
	// busy loop.
	var deadline time.Time
	if timeout > 0 {
		deadline = time.Now().Add(timeout)
	}
	fds := []unix.PollFd{
		{Fd: int32(q.fd), Events: unix.POLLIN},
		{Fd: int32(q.wake), Events: unix.POLLIN},
	}
	for {
		ms := -1
		if timeout > 0 {
			left := time.Until(deadline)
			if left <= 0 {
				return 0, nil
			}
			if ms = int(left.Milliseconds()); ms == 0 {
				ms = 1
			}
		}
		fds[0].Revents, fds[1].Revents = 0, 0
		n, err := unix.Poll(fds, ms)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return 0, fmt.Errorf("afpacket: poll: %w", err)
		}
		if q.closed.Load() || fds[1].Revents != 0 {
			return 0, packetio.ErrClosed
		}
		if err := q.SocketEvents(fds[0].Revents); err != nil {
			return 0, err
		}
		if n == 0 {
			return 0, nil // timed out
		}
		if r := q.ready(); r > 0 {
			return r, nil
		}
		// Spurious: readable for some reason that is not a block of packets.
	}
}

// SocketEvents deals with what poll(2) reported on [RxQueue.Fd] besides
// readable data, for a caller that polls the descriptor itself rather than
// calling Poll. Poll calls it too.
//
// The kernel raises ENETDOWN on a bound packet socket when its interface goes
// down, and poll keeps reporting POLLERR until the error is read. That is a
// link going down, not a broken socket: SocketEvents reads it, which clears it,
// counts it in Stats().Backend["net_down"], and returns nil, so the caller can
// go on waiting. A caller that instead treats POLLERR as readiness and polls
// again spins a core for as long as the link stays down. Reading the error also
// keeps it from failing the first transmit after the link comes back.
//
// It returns [packetio.ErrClosed] once the queue is closed, and an error for
// anything else: a hung-up or invalid socket, or a socket error other than
// ENETDOWN.
func (q *RxQueue) SocketEvents(revents int16) error {
	if q.closed.Load() {
		return packetio.ErrClosed
	}
	if revents&(unix.POLLHUP|unix.POLLNVAL) != 0 {
		return fmt.Errorf("afpacket: poll reported 0x%x on the socket", revents)
	}
	if revents&unix.POLLERR == 0 {
		return nil
	}
	// The socket is the Device's, closed after this queue's Close, which
	// takes ringMu: holding it with closed checked inside keeps the
	// descriptor this queue's for the length of the call.
	q.ringMu.Lock()
	if q.closed.Load() {
		q.ringMu.Unlock()
		return packetio.ErrClosed
	}
	soErr, err := unix.GetsockoptInt(q.fd, unix.SOL_SOCKET, unix.SO_ERROR)
	if err == nil && soErr == 0 {
		// The socket is shared with transmit, and a send consumes the same
		// pending error: between the wakeup and this read, a successful
		// transmit may have taken it. Look again; an error that has gone is
		// no error, and one still reported is returned below so that it is
		// not spun on.
		fds := []unix.PollFd{{Fd: int32(q.fd), Events: unix.POLLIN}}
		if _, perr := unix.Poll(fds, 0); perr == nil && fds[0].Revents&unix.POLLERR == 0 {
			q.ringMu.Unlock()
			return nil
		}
		// Still reported: the link may have gone down again since the read,
		// which is a new error to read, not a condition without one.
		soErr, err = unix.GetsockoptInt(q.fd, unix.SOL_SOCKET, unix.SO_ERROR)
		if err == nil && soErr == 0 {
			// And transmit may have taken that one too.
			if _, perr := unix.Poll(fds, 0); perr == nil && fds[0].Revents&unix.POLLERR == 0 {
				q.ringMu.Unlock()
				return nil
			}
		}
	}
	q.ringMu.Unlock()
	switch {
	case err != nil:
		return fmt.Errorf("afpacket: poll reported 0x%x and the socket error cannot be read: %w", revents, err)
	case unix.Errno(soErr) == unix.ENETDOWN:
		q.netDown.Add(1)
		return nil
	case soErr != 0:
		return fmt.Errorf("afpacket: socket error: %w", unix.Errno(soErr))
	default:
		// POLLERR with no error to read is not a condition this backend
		// knows; returning it keeps a caller from spinning on it unseen.
		return fmt.Errorf("afpacket: poll reported 0x%x with no socket error", revents)
	}
}

// ready reports how many packets the ring knows are waiting, without consuming
// them. It takes ringMu because Poll's caller may be racing a Close.
func (q *RxQueue) ready() int {
	q.ringMu.Lock()
	defer q.ringMu.Unlock()
	return q.ring.ready()
}

// Waiting reports whether a batch of n packets is waiting to be received,
// without receiving them. It is for a caller that would rather take packets
// several at a time and has to decide whether to take the few that are there
// or look again shortly, which is the caller's decision to make and only
// matters under [WithLowLatency]: there a queue is ready from its first
// packet, where the default ring hands packets over a block at a time and has
// done the batching already.
//
// A packet too big for a ring slot counts as a batch by itself. It is a
// segmentation super-frame, which is tens of packets' worth of work, and the
// connection that sent it is waiting for the acknowledgement.
//
// The cost is two reads of ring memory whatever n is, so it can be asked every
// time round a loop. The answer can be true with fewer than n packets ready,
// when the kernel is still writing one of them; it is never true for an empty
// queue. Like Receive, it must not run during Close.
func (q *RxQueue) Waiting(n int) bool {
	if q.closed.Load() {
		return false
	}
	return q.ring.waiting(n)
}

// Receive copies up to max packets out of the ring into free frames and returns
// descriptors naming them. The returned slice is reused by the next call.
//
// With [WithMultiBuffer] a packet larger than one frame is laid across several,
// every one but the last carrying [packetio.OptContinued]; without it such a
// packet is counted oversize and dropped.
//
// Either way a packet is delivered whole or not at all: half a packet is not a
// shorter packet, it is a fragment the caller cannot recognise as one. What
// happens to a packet that will not fit depends on which room ran out. If the
// frames are momentarily gone, or this batch is simply full, it stays in the
// ring and arrives next call. If it needs more slots than max, no call of this
// size can ever take it, so it is counted oversize and dropped rather than
// retried forever -- waiting would stop the queue for good. Size the batch for
// the traffic: a packet of n bytes needs ceil(n/[Device.MaxFrameSize]) slots,
// so a forwarder carrying 64 KB super-frames over 2 KB frames wants max of at
// least 33.
func (q *RxQueue) Receive(max int) []packetio.Desc {
	d, _ := q.receive(max, false)
	return d
}

// ReceiveOffload is Receive, and also returns the segmentation and checksum
// metadata the kernel reported for each frame. Without [WithGSO] every Offload
// is the zero value, which means an ordinary frame.
//
// An ordinary frame delivered with only a partial checksum is finished here,
// and its OffloadNeedsCsum is cleared, because after that nobody downstream
// has to finish anything. A super-frame is left alone: its partial is what the
// segmenter works from, so the flag stays set and the frame keeps its partial
// all the way to whoever cuts it up. A packet spread across several frames by
// [WithMultiBuffer] is likewise left alone, because no one frame holds all the
// bytes the sum covers: its OffloadNeedsCsum stays set on the first descriptor
// and finishing it is the caller's job, after the chain is back together. A
// frame whose offsets did not fit is delivered untouched with the flag still
// set, and counted in Stats().Backend["bad_checksum"].
//
// It implements [packetio.OffloadReceiver].
func (q *RxQueue) ReceiveOffload(max int) ([]packetio.Desc, []packetio.Offload) {
	return q.receive(max, false)
}

// ReceiveTimestamps is Receive, and also returns when the kernel stamped each
// frame, in nanoseconds.
//
// The clock is CLOCK_REALTIME: this backend does not offer PACKET_TIMESTAMP,
// so it is always the kernel's wall-clock reading as the frame went into the
// ring, not the wire time a NIC would record. Being the wall clock, it can
// step: an adjustment moves these stamps with it, so a long measurement should
// treat a large jump as the clock being set rather than as traffic.
//
// Offload metadata is not carried on this path. A device opened [WithGSO]
// whose caller needs both should use ReceiveOffload and read the times from
// its own clock, or open a second queue.
//
// It implements [packetio.TimestampReceiver].
func (q *RxQueue) ReceiveTimestamps(max int) ([]packetio.Desc, []uint64) {
	d, _ := q.receive(max, true)
	if d == nil {
		return nil, nil
	}
	return d, q.tss[:len(d)]
}

func (q *RxQueue) receive(max int, wantTimestamps bool) ([]packetio.Desc, []packetio.Offload) {
	if q.closed.Load() || max <= 0 {
		return nil, nil
	}
	max = min(max, q.region.NumFrames()) // there can not be more, and the slices below are this long
	// The old cap here -- blockSize/frameSize -- came from a TPACKET_V3 field
	// the kernel does not use as a delivery bound: V3 packs frames into a
	// block by BYTES, so a 64 KiB block holds ~40 full-size packets, not 32,
	// and hundreds of small ones. Capping at 32 split every block into two
	// deliveries and held the block from the kernel across the caller's whole
	// processing pass. The ring now drains across consecutive ready blocks up
	// to the caller's max, like every other backend.
	if cap(q.lens) < max {
		q.lens = make([]int, max)
	}
	if cap(q.offs) < max {
		q.offs = make([]packetio.Offload, max)
	}
	// Only a chaining ring reports which slots continue into the next; a
	// caller that never sees a chain never pays for the slice.
	var cont []bool
	if q.chain {
		if cap(q.cont) < max {
			q.cont = make([]bool, max)
		}
		cont = q.cont[:max]
		for i := range cont {
			cont[i] = false
		}
	}
	// Only a caller that asked pays for the walk to fill this; the ring skips
	// the read entirely when it is nil.
	var tss []uint64
	if wantTimestamps {
		if cap(q.tss) < max {
			q.tss = make([]uint64, max)
		}
		tss = q.tss[:max]
	}
	q.descs = q.descs[:0]

	// One frame is taken per output slot. read may call this more than once for
	// the same slot, when it skipped an oversized frame, so hand back the frame
	// already allocated for that slot rather than a fresh one -- otherwise the
	// descriptors and the lengths would drift out of step by one for every skip.
	got := q.ring.read(max, func(i int) []byte {
		if i < len(q.descs) {
			return q.region.Writable(q.descs[i])
		}
		q.addrs = q.pool.Pop(1, q.addrs[:0])
		if len(q.addrs) == 0 {
			return nil
		}
		q.descs = append(q.descs, packetio.Desc{Addr: q.addrs[0] + frameHeadroom})
		return q.region.Writable(q.descs[i])
	}, q.lens[:max], q.offs[:max], tss, cont)

	// A frame may have been taken for a slot that produced nothing, when the
	// walk ended on an oversized frame. Give those back -- by frame start,
	// because a descriptor points frameHeadroom bytes into its frame and the
	// pool refuses an address that is not a frame boundary. Pushing the
	// descriptor address instead loses the frame for the life of the queue
	// and counts it in Rejected.
	for i := len(q.descs) - 1; i >= got; i-- {
		q.pool.Push(q.pool.Base(q.descs[i].Addr))
	}
	q.descs = q.descs[:got]
	var bytes uint64
	for i := range q.descs {
		q.descs[i].Len = uint32(q.lens[i])
		if cont != nil && cont[i] {
			// This frame is one piece of a larger packet; the piece after it
			// carries the rest.
			q.descs[i].Options |= packetio.OptContinued
		}
		bytes += uint64(q.lens[i])
	}
	if got > 0 {
		// One atomic add per batch, not one per packet.
		q.batches.Add(1)
		q.bytes.Add(bytes)
	}
	if got == 0 && q.pool.Len() == 0 {
		q.empty.Add(1)
	}
	// An ordinary frame carrying only a pseudo-header sum is finished here; a
	// super-frame is not, because its partial is what the segmenter works
	// from. completeOffloads has the whole argument.
	//
	// Without a vnet header the kernel never reports a partial checksum, and
	// this would still walk every descriptor to discover that; skip it
	// outright on the configuration nearly everyone runs.
	if !q.vnet {
		return q.descs, q.offs[:got]
	}
	var completed []bool
	if cont != nil {
		completed = cont[:got]
	}
	if bad := completeOffloads(q.offs[:got], completed, func(i int) []byte {
		return q.region.Frame(q.descs[i])
	}); bad != 0 {
		q.badCsum.Add(uint64(bad))
	}
	return q.descs, q.offs[:got]
}

// Fd is the receive socket's file descriptor, for a caller that must wait on
// several queues at once.
//
// Poll covers the ordinary case: one queue, its own wakeup on close. A caller
// driving several devices from one goroutine needs them all in a single
// poll(2) alongside its own wake descriptors, and cannot get that by calling
// Poll per queue. This is the afpacket twin of the afxdp backend's Socket().
//
// The descriptor belongs to the queue: poll it, do not read, close, or
// otherwise operate on it, and do not use it after Close.
func (q *RxQueue) Fd() int { return q.fd }

// Recycle returns received frames to the pool. A frame this pool does not own
// is refused there and counted, not silently accepted.
func (q *RxQueue) Recycle(descs []packetio.Desc) {
	for _, d := range descs {
		q.pool.Push(q.pool.Base(d.Addr))
	}
}

// NumFreeFillSlots is how many frames could be received into now. The kernel
// owns the ring, so a free frame is a free slot.
func (q *RxQueue) NumFreeFillSlots() int { return q.pool.Len() }

// NumFreeFrames is how many frames are in the free pool.
func (q *RxQueue) NumFreeFrames() int { return q.pool.Len() }

// NumReceived is at least how many packets Receive would return now: it counts
// the block the ring is on, and Receive drains across every block that is
// ready, so a busy queue often has more waiting than this reports. Under
// [WithLowLatency] it counts ready packets one by one and stops at 32.
func (q *RxQueue) NumReceived() int {
	if q.closed.Load() {
		return 0
	}
	return q.ready()
}

// Stats reports what this queue received, plus what the kernel dropped on its
// behalf. The kernel figure is the important one: it is the only evidence that
// a receiver fell behind, and it is invisible everywhere else.
//
// Packets counts frames, not wire packets: a packet delivered as a chain of
// several under [WithMultiBuffer] counts once per frame, which is what keeps
// it consistent with the pool arithmetic. Backend["oversize"] is every packet
// dropped for not fitting, and Backend["batch_too_small"] is the part of that
// caused by the caller's max rather than its frame size -- the part a bigger
// batch would have fixed. Backend["net_down"] counts the times the interface
// went down under the socket.
//
// Under [WithLowLatency] there are two more. Backend["socket_copies"] is how
// many packets were too big for a ring slot and came through the socket queue
// instead, one system call each: with segmentation offload that is every
// super-frame and is expected, and without it a number that keeps pace with
// Packets means the interface MTU was raised after the device was opened.
// Backend["copy_mismatch"] should stay at zero; it counts packets from the
// socket queue that were not the length their ring slot said, which would mean
// the kernel does not keep the two in step the way this backend relies on.
func (q *RxQueue) Stats() (packetio.RxStats, error) {
	if !q.closed.Load() {
		q.readKernelStats()
	}
	c := q.ring.counters()
	backend := map[string]uint64{
		// A block freeze is the signal that this reader is too slow: the
		// kernel had no block to fill and had to wait for one back. The slot
		// ring has no such event, and its losses are all in Dropped.
		"freeze_q_count":  q.freeze.Load(),
		"bad_checksum":    q.badCsum.Load(),
		"oversize":        c.oversize,
		"batch_too_small": c.batchTooSmall,
		"pool_rejected":   q.pool.Rejected(),
		"net_down":        q.netDown.Load(),
	}
	if _, slots := q.ring.(*ring2); slots {
		backend["socket_copies"] = c.copies
		backend["copy_mismatch"] = c.mismatch
	}
	return packetio.RxStats{
		Packets:   c.packets,
		Batches:   q.batches.Load(),
		Bytes:     q.bytes.Load(),
		Polls:     q.polls.Load(),
		PoolEmpty: q.empty.Load(),
		Errors:    c.oversize + q.badCsum.Load(),
		Dropped:   q.drops.Load(),
		Backend:   backend,
	}, nil
}

// tpacketStatsV3 is struct tpacket_stats_v3, read through PACKET_STATISTICS.
type tpacketStatsV3 struct {
	packets      uint32
	drops        uint32
	freezeQCount uint32
}

// readKernelStats adds this socket's counters to the running totals. The
// getsockopt resets the kernel's copy, which is why they are accumulated here
// rather than reported raw.
func (q *RxQueue) readKernelStats() {
	var st tpacketStatsV3
	size := uint32(unsafe.Sizeof(st))
	if _, _, e := unix.Syscall6(unix.SYS_GETSOCKOPT, uintptr(q.fd),
		uintptr(unix.SOL_PACKET), uintptr(unix.PACKET_STATISTICS),
		uintptr(unsafe.Pointer(&st)), uintptr(unsafe.Pointer(&size)), 0); e != 0 {
		return
	}
	q.drops.Add(uint64(st.drops))
	q.freeze.Add(uint64(st.freezeQCount))
}

// Close stops the queue, waking any goroutine blocked in Poll, and unmaps its
// ring. The socket belongs to the Device. It is safe to call twice.
func (q *RxQueue) Close() error {
	// A second Close waits for the first to finish: the Device closes the
	// socket once its queues' Close returns, and a SocketEvents that is
	// still reading it must be done first.
	q.closeMu.Lock()
	defer q.closeMu.Unlock()
	if q.closed.Swap(true) {
		return nil
	}
	// Take the counters one last time while the socket is still open.
	q.readKernelStats()
	// Wake the poller before anything is unmapped, so it sees closed rather
	// than a ring that has gone.
	var one [8]byte
	one[7] = 1
	unix.Write(q.wake, one[:])
	q.ringMu.Lock()
	err := q.ring.close()
	q.ringMu.Unlock()
	if e := unix.Close(q.wake); e != nil && err == nil {
		err = fmt.Errorf("afpacket: closing the wake eventfd: %w", e)
	}
	return err
}

// Err reports that the queue is out of service, or nil.
//
// A packet socket has no failure that outlives one call: a ring that fills is
// backpressure and its drops are counted, not a fault. So this is nil until
// the queue is closed.
func (q *RxQueue) Err() error {
	if q.closed.Load() {
		return packetio.ErrClosed
	}
	return nil
}

var (
	_ packetio.TimestampReceiver = (*RxQueue)(nil)
	_ packetio.RxQueue           = (*RxQueue)(nil)
	_ packetio.OffloadReceiver   = (*RxQueue)(nil)
)
