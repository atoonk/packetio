//go:build linux

package afpacket

// TPACKET_V2 mmap receive ring, the one WithLowLatency selects.
//
// The V3 ring in tpacket.go hands packets over a block at a time, and a block
// that is not full is handed over only when its retire timer fires. The timer
// is a millisecond, so a lone packet -- a ping, one request of a
// request/response exchange -- waits up to a millisecond in the ring at every
// hop that receives this way. On a veth pair a parked reader wakes 0.9 ms
// after a lone packet is sent. Between two pods on two nodes, with four such
// queues on the path each way, that came to 5 ms a ping and 200 requests a
// second on one connection, where the kernel's own forwarding does 8,400.
//
// V2 is slot-based. Every packet gets its own fixed-size slot with its own
// status word, and the kernel wakes the socket for every packet it stores.
// There is no timer and nothing to retire: a reader parked in poll(2) runs as
// the packet arrives.
//
// The price of a fixed slot is that it has to be as big as the biggest packet,
// and with segmentation offload the biggest packet is 64 KB while nearly all of
// them are a hundred bytes. Slots that size give a ring of a few hundred
// packets in the memory that should hold thousands. So the slots here are
// sized for the interface MTU, and PACKET_COPY_THRESH covers what is bigger: a
// packet that does not fit its slot is kept whole on the socket's ordinary
// receive queue, and the slot is flagged TP_STATUS_COPY to hold its place in
// the order. The reader fetches that packet with one recvfrom when it reaches
// the slot. One system call for a 64 KB super-frame is cheap; one for every
// packet would not be, which is why the MTU decides the slot size.
//
// What this code relies on the kernel for, all of it in tpacket_rcv:
//
//   - A slot is flagged TP_STATUS_COPY if and only if its packet was put on the
//     socket queue, and both happen under one lock, so the queue holds exactly
//     the flagged slots' packets in slot order. The reader keeps its half of
//     that: it takes one packet off the queue for every flagged slot it
//     releases, whatever else is wrong with the slot.
//   - Configuring the ring empties the socket queue, so nothing that arrived
//     between bind and here is mistaken for a flagged slot's packet.
//   - A packet that did not fit and could not be queued -- the socket's receive
//     buffer was full -- is stored clipped, with tp_snaplen below tp_len and no
//     flag. It is counted oversize and skipped, never delivered short.
//
// The slot header gives the true length of a queued packet, and what comes off
// the queue is checked against it. A difference is counted (copy_mismatch) and
// nothing else: it cannot happen while the first point holds, and a counter
// that stays at zero is how a kernel this was never run on shows that it does.

import (
	"fmt"
	"sync/atomic"
	"unsafe"

	"github.com/atoonk/packetio"
	"golang.org/x/sys/unix"
)

const (
	tpacketV2        = 1      // TPACKET_V2
	packetCopyThresh = 7      // PACKET_COPY_THRESH
	tpStatusCopy     = 1 << 1 // the packet is on the socket queue, not in the slot
)

// Slot ring geometry.
//
// The kernel puts a packet 66 bytes into its slot, 76 with a virtio header in
// front (TestVethSlotPacketOffset asks it), and an Ethernet header and a tag
// the kernel did not strip come on top of the MTU. slotOverhead is all of
// that, rounded up. A 1500-byte MTU fits the 2048-byte slot the V3 ring's
// frames already were; a 9000-byte one gets 16384, and an MTU beyond that
// takes the socket queue for its full-size packets, which works and costs a
// system call each.
//
// The ring is 4 MiB, less than half the V3 ring's 10, but never fewer than 512
// slots, which makes it 8 MiB at the largest slot: a burst of small packets
// needs slots, not bytes.
const (
	slotSizeMin   = rxFrameSize
	slotSizeMax   = 16384
	slotOverhead  = 128
	slotRingBytes = 4 << 20
	slotsMin      = 512
)

// landSize is the buffer one packet from the socket queue is read into. The
// same 17 pages as a GSO ring frame, for the same reason: a full 65535-byte
// packet, its Ethernet header and the virtio header in front.
const landSize = gsoFrameSize

// tpacketReq is struct tpacket_req, the PACKET_RX_RING request under V2.
type tpacketReq struct {
	blockSize uint32
	blockNr   uint32
	frameSize uint32
	frameNr   uint32
}

// tpacket2Hdr is struct tpacket2_hdr, the header at the start of every slot.
type tpacket2Hdr struct {
	tpStatus   uint32
	tpLen      uint32
	tpSnaplen  uint32
	tpMac      uint16
	tpNet      uint16
	tpSec      uint32
	tpNsec     uint32
	tpVlanTci  uint16
	tpVlanTpid uint16
	tpPadding  [4]uint8
}

// slotHdrLen is how far into a slot a packet can start at the earliest: past
// the header. The kernel starts it later than this; the reader only needs to
// know that tp_mac does not point into the header it is reading.
const slotHdrLen = uint32(unsafe.Sizeof(tpacket2Hdr{}))

// ring2 is one socket's mapped slot ring and the cursor into it. Like ring, it
// is walked by a single goroutine.
type ring2 struct {
	fd       int
	mem      []byte
	slotSize uint32
	slots    uint32
	head     uint32 // the next slot to read

	// land holds one packet taken off the socket queue for a TP_STATUS_COPY
	// slot. landLen is its length, and stays set while the packet waits for
	// frames or batch room, so the next call delivers it without reading the
	// queue again: the queue has only one packet per flagged slot to give.
	land    []byte
	landLen int

	vnet  bool
	chain bool

	// The first three mean what they mean on ring. copies counts packets that
	// came through the socket queue, and mismatch the ones whose length there
	// was not the length their slot gave; see the top of this file.
	oversize      atomic.Uint64
	batchTooSmall atomic.Uint64
	packets       atomic.Uint64
	copies        atomic.Uint64
	mismatch      atomic.Uint64
}

// slotGeometry returns the slot size for an interface MTU and how many slots
// the ring gets.
func slotGeometry(mtu int) (size, slots uint32) {
	size = slotSizeMin
	for size < slotSizeMax && int(size) < mtu+slotOverhead {
		size <<= 1
	}
	return size, max(slotRingBytes/size, slotsMin)
}

// setupRing2 switches the socket to TPACKET_V2, turns on the copy threshold
// and maps the slot ring. As with setupRing, PACKET_VNET_HDR is the caller's
// to set first.
func setupRing2(fd int, vnet, chain bool, mtu, rcvbuf int) (*ring2, error) {
	if err := unix.SetsockoptInt(fd, unix.SOL_PACKET, packetVersion, tpacketV2); err != nil {
		return nil, fmt.Errorf("PACKET_VERSION v2: %w", err)
	}
	// Any value but zero turns it on: the kernel treats it as a flag, not as a
	// length. Without it a packet too big for its slot is clipped, and the
	// reader would drop every super-frame, so this failing fails the open.
	if err := unix.SetsockoptInt(fd, unix.SOL_PACKET, packetCopyThresh, 1); err != nil {
		return nil, fmt.Errorf("PACKET_COPY_THRESH: %w", err)
	}
	// The socket queue is where the big packets wait, so unlike the V3 ring
	// this one needs its receive buffer. The caller has already asked for it
	// with SO_RCVBUF, which the kernel caps at rmem_max -- 208 KiB unless
	// someone raised it, room for three super-frames. Ask again past the cap.
	// That needs CAP_NET_ADMIN, and without it the capped buffer stands: big
	// packets that find it full are clipped by the kernel and counted oversize
	// here.
	unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_RCVBUFFORCE, rcvbuf)

	size, slots := slotGeometry(mtu)
	perBlock := uint32(rxBlockSize) / size
	req := tpacketReq{
		blockSize: rxBlockSize,
		blockNr:   slots / perBlock,
		frameSize: size,
		frameNr:   slots,
	}
	if _, _, e := unix.Syscall6(unix.SYS_SETSOCKOPT, uintptr(fd),
		uintptr(unix.SOL_PACKET), uintptr(packetRxRing),
		uintptr(unsafe.Pointer(&req)), unsafe.Sizeof(req), 0); e != 0 {
		return nil, fmt.Errorf("PACKET_RX_RING v2: %w", e)
	}
	bytes := int(req.blockSize * req.blockNr)
	mem, err := unix.Mmap(fd, 0, bytes, unix.PROT_READ|unix.PROT_WRITE,
		unix.MAP_SHARED|unix.MAP_LOCKED)
	if err != nil {
		// As for the V3 ring: it works unlocked, and a ring that is configured
		// but could not be mapped has to be unconfigured again.
		mem, err = unix.Mmap(fd, 0, bytes, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
		if err != nil {
			teardownRing(fd)
			return nil, fmt.Errorf("mmap rx ring (%d bytes): %w", bytes, err)
		}
	}
	return &ring2{
		fd:       fd,
		mem:      mem,
		slotSize: size,
		slots:    slots,
		land:     make([]byte, landSize),
		vnet:     vnet,
		chain:    chain,
	}, nil
}

func (r *ring2) close() error {
	if r.mem == nil {
		return nil
	}
	err := unix.Munmap(r.mem)
	r.mem = nil
	// teardownRing sends the V3 request, which is longer than the V2 one. The
	// kernel reads only as much of it as the socket's version defines, and all
	// of it is zero.
	teardownRing(r.fd)
	if err != nil {
		return fmt.Errorf("unmapping rx ring: %w", err)
	}
	return nil
}

func (r *ring2) counters() ringCounters {
	return ringCounters{
		packets:       r.packets.Load(),
		oversize:      r.oversize.Load(),
		batchTooSmall: r.batchTooSmall.Load(),
		copies:        r.copies.Load(),
		mismatch:      r.mismatch.Load(),
	}
}

// hdr returns the header of slot i. Indexing the mapped slice keeps the access
// bounds-checked, as in ring.blockDesc.
func (r *ring2) hdr(i uint32) *tpacket2Hdr {
	return (*tpacket2Hdr)(unsafe.Pointer(&r.mem[i*r.slotSize]))
}

// step returns the slot after i.
func (r *ring2) step(i uint32) uint32 {
	if i++; i == r.slots {
		return 0
	}
	return i
}

// release hands the slot at head back to the kernel and moves on. Only after
// everything wanted from the slot has been copied out: the kernel may write
// the next packet into it the moment the status changes.
func (r *ring2) release(h *tpacket2Hdr) {
	atomic.StoreUint32(&h.tpStatus, tpStatusKernel)
	r.head = r.step(r.head)
}

// ready counts the packets waiting from head on, no further than one V3
// block's worth: the callers want to know that there is work and roughly how
// much, and the walk reads one header per packet it counts.
func (r *ring2) ready() int {
	if r.mem == nil {
		return 0
	}
	n := 0
	for i := r.head; n < rxFramesPerBlock; i = r.step(i) {
		if atomic.LoadUint32(&r.hdr(i).tpStatus)&tpStatusUser == 0 {
			break
		}
		n++
	}
	return n
}

// waiting reports whether a batch of n is waiting: n packets or more, or a
// packet at head that came through the socket queue, which is a super-frame
// and a batch by itself. It reads two headers whatever n is, by looking at the
// slot n-1 ahead rather than counting up to it. The kernel fills slots in
// order, so that one being ready means the ones before it are, or are about to
// be: two CPUs can finish their slots out of order, and then read returns
// fewer than n, which a caller batching for efficiency does not mind.
func (r *ring2) waiting(n int) bool {
	if r.mem == nil {
		return false
	}
	st := atomic.LoadUint32(&r.hdr(r.head).tpStatus)
	if st&tpStatusUser == 0 {
		return false
	}
	if n <= 1 || st&tpStatusCopy != 0 {
		return true
	}
	i := r.head + uint32(min(n, int(r.slots))) - 1
	if i >= r.slots {
		i -= r.slots
	}
	return atomic.LoadUint32(&r.hdr(i).tpStatus)&tpStatusUser != 0
}

// fetchResult is what fetch made of the socket queue.
type fetchResult int

const (
	fetched     fetchResult = iota // the packet is in land
	fetchFailed                    // nothing usable: release the slot
	fetchLater                     // the read was spent on an error; keep the slot
)

// fetch takes the next packet off the socket queue into land, for a slot whose
// header says it should be want bytes long. It reports fetchFailed when there
// was nothing usable, an empty queue or a packet bigger than land, and
// fetchLater when the read returned ENETDOWN.
//
// A link that went down leaves ENETDOWN pending on the socket, and a read
// consumes it instead of the packet, which is still queued. Releasing the slot
// then would leave the queue one ahead of the ring for the life of the socket,
// every later packet paired with the wrong slot. The slot is kept instead, and
// the next read takes the packet. Each read consumes one pending error, so
// this always moves on.
func (r *ring2) fetch(want uint32) fetchResult {
	hl := 0
	if r.vnet {
		hl = packetio.OffloadHdrLen
	}
	for {
		// MSG_TRUNC makes the return value the packet's real length, so one
		// that was cut to fit land is seen as such. Raw, because unix.Recvfrom
		// allocates a sockaddr for every call.
		n, _, errno := unix.Syscall6(unix.SYS_RECVFROM, uintptr(r.fd),
			uintptr(unsafe.Pointer(&r.land[0])), uintptr(len(r.land)),
			uintptr(unix.MSG_DONTWAIT|unix.MSG_TRUNC), 0, 0)
		if errno == unix.EINTR {
			continue
		}
		if errno == unix.ENETDOWN {
			return fetchLater
		}
		if errno != 0 {
			// A flagged slot with nothing behind it.
			r.mismatch.Add(1)
			return fetchFailed
		}
		r.copies.Add(1)
		if int(n)-hl != int(want) {
			r.mismatch.Add(1)
		}
		if int(n) <= hl || int(n) > len(r.land) {
			return fetchFailed
		}
		r.landLen = int(n)
		return fetched
	}
}

// read drains ready slots into the buffers dst yields and returns how many it
// filled. Its contract is ring.read's, word for word: it never blocks, dst may
// be asked for the same i twice, a packet is delivered whole or not at all, and
// one that cannot be finished now stays where it is for the next call.
func (r *ring2) read(max int, dst func(i int) []byte, lens []int, offs []packetio.Offload, tss []uint64, cont []bool) int {
	out := 0
	hl := uint32(0)
	if r.vnet {
		hl = packetio.OffloadHdrLen
	}
	for out < max {
		h := r.hdr(r.head)
		st := atomic.LoadUint32(&h.tpStatus)
		if st&tpStatusUser == 0 {
			break
		}

		var pkt, vhdr []byte
		if st&tpStatusCopy != 0 {
			// The packet is the next one on the socket queue. Take it before
			// looking at anything else in the slot: a flagged slot released
			// without its packet would leave the queue one ahead of the ring
			// for the life of the socket.
			if r.landLen == 0 {
				switch r.fetch(h.tpLen) {
				case fetchLater:
					// The slot stays, for the next call: see fetch.
					r.packets.Add(uint64(out))
					return out
				case fetchFailed:
					r.oversize.Add(1)
					r.release(h)
					continue
				}
			}
			pkt, vhdr = r.land[hl:r.landLen], r.land[:hl]
		} else {
			mac, snap := uint32(h.tpMac), h.tpSnaplen
			// Every one of these is kernel-written, and the reader distrusts
			// them as the V3 walk distrusts its own. tp_mac must leave the
			// header, and the virtio header in front of the packet, inside
			// the slot. Subtract, never add: tp_mac + tp_snaplen would wrap.
			// And a packet with tp_snaplen below tp_len was clipped, which is
			// a truncated packet with a plausible length.
			if mac < slotHdrLen+hl || mac > r.slotSize || snap > r.slotSize-mac || snap < h.tpLen {
				r.oversize.Add(1)
				r.release(h)
				continue
			}
			d := r.head*r.slotSize + mac
			pkt, vhdr = r.mem[d:d+snap], r.mem[d-hl:d]
		}

		// The kernel strips the 802.1Q tag into the slot header, for a packet
		// on the socket queue as well. Put it back.
		tagLen, tpid, tci := 0, uint16(0), uint16(0)
		if st&tpStatusVlanValid != 0 && len(pkt) >= 12 {
			if tpid = h.tpVlanTpid; tpid == 0 {
				tpid = 0x8100
			}
			tci, tagLen = h.tpVlanTci, 4
		}

		n, res := place(pkt, tagLen, tpid, tci, r.chain, out, max, dst, lens, cont)
		switch res {
		case placeLater:
			// Frames or batch room ran out. Both will be there next time, and
			// so will the packet: the slot is still ours, and so is land.
			r.packets.Add(uint64(out))
			return out
		case placeNever, placeBatchTooSmall:
			if res == placeBatchTooSmall {
				r.batchTooSmall.Add(1)
			}
			r.oversize.Add(1)
			r.landLen = 0
			r.release(h)
			continue
		}
		if offs != nil {
			// Metadata rides the packet's first slot, and the rest are cleared
			// for the reason given in ring.read.
			var o packetio.Offload
			if r.vnet {
				o = shiftOffload(packetio.UnmarshalOffload(vhdr), tagLen)
			}
			offs[out] = o
			for i := out + 1; i < out+n; i++ {
				offs[i] = packetio.Offload{}
			}
		}
		if tss != nil {
			tss[out] = uint64(h.tpSec)*1e9 + uint64(h.tpNsec)
			for i := out + 1; i < out+n; i++ {
				tss[i] = 0
			}
		}
		out += n
		r.landLen = 0
		r.release(h)
	}
	r.packets.Add(uint64(out))
	return out
}

type placed int

const (
	placeOK            placed = iota
	placeNever                // too big for one buffer, and chaining is off
	placeBatchTooSmall        // needs more slots than the caller's whole batch
	placeLater                // no buffer or no slot now
)

// place copies one packet, with the VLAN tag the kernel stripped put back,
// into output slots starting at out, and reports how many it used. It is the
// single-buffer copy and ring.spread in one, for a packet held in a slice
// rather than at an offset in a V3 block, and follows the same rules: nothing
// is marked until the whole packet is placed, and what ran out decides whether
// the packet waits or is dropped.
func place(pkt []byte, tagLen int, tpid, tci uint16, chain bool, out, max int,
	dst func(i int) []byte, lens []int, cont []bool) (int, placed) {

	buf := dst(out)
	if buf == nil {
		return 0, placeLater
	}
	if len(pkt)+tagLen <= len(buf) {
		if tagLen != 0 {
			copy(buf[0:12], pkt[:12])
			buf[12], buf[13] = byte(tpid>>8), byte(tpid)
			buf[14], buf[15] = byte(tci>>8), byte(tci)
			copy(buf[16:], pkt[12:])
		} else {
			copy(buf, pkt)
		}
		lens[out] = len(pkt) + tagLen
		return 1, placeOK
	}
	if !chain {
		return 0, placeNever
	}

	var tag [4]byte
	var segs [3][]byte
	nsegs := 1
	segs[0] = pkt
	if tagLen != 0 {
		tag[0], tag[1] = byte(tpid>>8), byte(tpid)
		tag[2], tag[3] = byte(tci>>8), byte(tci)
		segs[0], segs[1], segs[2] = pkt[:12], tag[:], pkt[12:]
		nsegs = 3
	}
	n, seg, at := 0, 0, 0
	for seg < nsegs {
		if out+n >= max {
			if out == 0 {
				return 0, placeBatchTooSmall
			}
			return 0, placeLater
		}
		if buf = dst(out + n); buf == nil {
			return 0, placeLater
		}
		written := 0
		for seg < nsegs && written < len(buf) {
			c := copy(buf[written:], segs[seg][at:])
			written += c
			at += c
			if at == len(segs[seg]) {
				seg, at = seg+1, 0
			}
		}
		lens[out+n] = written
		n++
	}
	if cont != nil {
		for i := out; i < out+n-1; i++ {
			cont[i] = true
		}
		cont[out+n-1] = false
	}
	return n, placeOK
}
