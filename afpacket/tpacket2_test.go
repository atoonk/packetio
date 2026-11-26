//go:build linux

package afpacket

import (
	"bytes"
	"testing"
	"unsafe"

	"github.com/atoonk/packetio"
	"golang.org/x/sys/unix"
)

// The slot ring, walked in isolation: the ring is a plain slice laid out the
// way the kernel lays it out, and for a packet on the socket queue the socket
// is one end of a datagram socketpair, which hands packets back whole and in
// order exactly as a packet socket's queue does. None of this needs root.

const (
	testSlotSize = 2048
	testSlotMac  = 66 // where the kernel starts a packet in a V2 slot
)

// slotFrame is one packet as the kernel would store it. The zero value of
// every override means "what the kernel would write".
type slotFrame struct {
	data    []byte
	tpid    uint16
	tci     uint16
	mac     uint16 // override tp_mac
	snaplen uint32 // override tp_snaplen
	tpLen   uint32 // override tp_len
	sec     uint32
	nsec    uint32
	// queued puts the packet on the socket queue and flags the slot, as the
	// kernel does for one that does not fit.
	queued bool
}

func newTestRing2(slots uint32) *ring2 {
	return &ring2{
		fd:       -1,
		mem:      make([]byte, int(slots)*testSlotSize),
		slotSize: testSlotSize,
		slots:    slots,
		land:     make([]byte, landSize),
	}
}

// queueRing2 is newTestRing2 with a socket queue behind it. What is written to
// the returned descriptor is what the ring's recvfrom reads.
func queueRing2(t *testing.T, slots uint32) (*ring2, int) {
	t.Helper()
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_DGRAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("socketpair: %v", err)
	}
	t.Cleanup(func() { unix.Close(fds[0]); unix.Close(fds[1]) })
	// Room for a few super-frames in flight.
	unix.SetsockoptInt(fds[1], unix.SOL_SOCKET, unix.SO_SNDBUF, 1<<20)
	r := newTestRing2(slots)
	r.fd = fds[0]
	return r, fds[1]
}

// armSlot stores one packet in slot i and marks it ready for userspace. The
// virtio header of a vnet ring goes immediately in front of the packet, in the
// slot or on the queue, as the kernel puts it.
func armSlot(t *testing.T, r *ring2, peer int, i uint32, o packetio.Offload, fr slotFrame) {
	t.Helper()
	mac := fr.mac
	if mac == 0 {
		mac = testSlotMac
		if r.vnet {
			mac += packetio.OffloadHdrLen
		}
	}
	h := r.hdr(i)
	*h = tpacket2Hdr{
		tpLen:     uint32(len(fr.data)),
		tpSnaplen: uint32(len(fr.data)),
		tpMac:     mac,
		tpNet:     mac + 14,
		tpSec:     fr.sec,
		tpNsec:    fr.nsec,
	}
	status := uint32(tpStatusUser)
	if fr.tpid != 0 {
		status |= tpStatusVlanValid
		h.tpVlanTpid, h.tpVlanTci = fr.tpid, fr.tci
	}
	base := i * r.slotSize
	if fr.queued {
		status |= tpStatusCopy
		// The slot holds as much as fits, clipped, and says how long the packet
		// really was.
		room := r.slotSize - uint32(mac)
		h.tpSnaplen = min(h.tpSnaplen, room)
		copy(r.mem[base+uint32(mac):base+r.slotSize], fr.data)
		msg := fr.data
		if r.vnet {
			var vh [packetio.OffloadHdrLen]byte
			o.Marshal(vh[:])
			msg = append(vh[:], fr.data...)
		}
		if err := unix.Sendto(peer, msg, 0, nil); err != nil {
			t.Fatalf("queueing a %d-byte packet: %v", len(msg), err)
		}
	} else {
		if int(mac)+len(fr.data) <= int(r.slotSize) {
			copy(r.mem[base+uint32(mac):], fr.data)
		}
		if r.vnet && int(mac) >= packetio.OffloadHdrLen+int(slotHdrLen) && uint32(mac) <= r.slotSize {
			o.Marshal(r.mem[base+uint32(mac)-packetio.OffloadHdrLen : base+uint32(mac)])
		}
	}
	if fr.snaplen != 0 {
		h.tpSnaplen = fr.snaplen
	}
	if fr.tpLen != 0 {
		h.tpLen = fr.tpLen
	}
	h.tpStatus = status
}

type drained struct {
	pkts [][]byte
	offs []packetio.Offload
	tss  []uint64
	cont []bool
}

// drain2 reads up to max packets into fresh buffers of bufLen bytes. A buffer
// index at or past dry is refused, as a pool that ran out refuses it.
func drain2(r *ring2, max, bufLen, dry int) drained {
	bufs := make([][]byte, 0, max)
	lens := make([]int, max)
	offs := make([]packetio.Offload, max)
	tss := make([]uint64, max)
	cont := make([]bool, max)
	n := r.read(max, func(i int) []byte {
		if dry >= 0 && i >= dry {
			return nil
		}
		for len(bufs) <= i {
			bufs = append(bufs, make([]byte, bufLen))
		}
		return bufs[i]
	}, lens, offs, tss, cont)
	d := drained{offs: offs[:n], tss: tss[:n], cont: cont[:n]}
	for i := 0; i < n; i++ {
		d.pkts = append(d.pkts, bufs[i][:lens[i]])
	}
	return d
}

func noOffload() packetio.Offload { return packetio.Offload{} }

// kernelOwns reports whether slot i has been handed back.
func kernelOwns(r *ring2, i uint32) bool { return r.hdr(i).tpStatus == tpStatusKernel }

func TestSlotLayoutMatchesKernelStructs(t *testing.T) {
	// struct tpacket2_hdr and struct tpacket_req from <linux/if_packet.h>. A
	// field out of place here reads lengths out of timestamps, silently.
	var h tpacket2Hdr
	if got := unsafe.Sizeof(h); got != 32 {
		t.Errorf("tpacket2Hdr is %d bytes, want 32", got)
	}
	for _, f := range []struct {
		name string
		got  uintptr
		want uintptr
	}{
		{"tp_status", unsafe.Offsetof(h.tpStatus), 0},
		{"tp_len", unsafe.Offsetof(h.tpLen), 4},
		{"tp_snaplen", unsafe.Offsetof(h.tpSnaplen), 8},
		{"tp_mac", unsafe.Offsetof(h.tpMac), 12},
		{"tp_net", unsafe.Offsetof(h.tpNet), 14},
		{"tp_sec", unsafe.Offsetof(h.tpSec), 16},
		{"tp_nsec", unsafe.Offsetof(h.tpNsec), 20},
		{"tp_vlan_tci", unsafe.Offsetof(h.tpVlanTci), 24},
		{"tp_vlan_tpid", unsafe.Offsetof(h.tpVlanTpid), 26},
	} {
		if f.got != f.want {
			t.Errorf("%s is at offset %d, want %d", f.name, f.got, f.want)
		}
	}
	if got := unsafe.Sizeof(tpacketReq{}); got != 16 {
		t.Errorf("tpacketReq is %d bytes, want 16", got)
	}
}

// The ring the kernel is asked for has to be one it accepts: slots that divide
// a block evenly, and blocks that hold exactly the slots asked for. And a
// full-size packet at the MTU has to fit its slot, or every one of them costs
// a system call.
func TestSlotGeometry(t *testing.T) {
	for _, tc := range []struct {
		mtu         int
		size, slots uint32
	}{
		{1500, 2048, 2048},
		{1920, 2048, 2048},
		{1921, 4096, 1024},
		{4000, 8192, 512},
		{9000, 16384, 512},
		{9216, 16384, 512},
		{65535, 16384, 512}, // past the largest slot: the socket queue carries those
		{0, 2048, 2048},
	} {
		size, slots := slotGeometry(tc.mtu)
		if size != tc.size || slots != tc.slots {
			t.Errorf("MTU %d: %d slots of %d, want %d of %d", tc.mtu, slots, size, tc.slots, tc.size)
		}
		per := uint32(rxBlockSize) / size
		if rxBlockSize%size != 0 || slots%per != 0 {
			t.Errorf("MTU %d: %d slots of %d do not make whole %d-byte blocks", tc.mtu, slots, size, rxBlockSize)
		}
		if size < slotSizeMax {
			// 76 is where a packet starts with a virtio header in front, 14 the
			// Ethernet header and 8 two tags the kernel left in the packet.
			if need := 76 + 14 + 8 + tc.mtu; int(size) < need {
				t.Errorf("MTU %d: a full packet needs %d bytes of a %d-byte slot", tc.mtu, need, size)
			}
		}
	}
}

func TestSlotRingReadsPacketsInOrder(t *testing.T) {
	r := newTestRing2(8)
	for i := uint32(0); i < 3; i++ {
		armSlot(t, r, -1, i, noOffload(), slotFrame{data: eth(byte(i+1), 40+int(i))})
	}
	d := drain2(r, 8, 256, -1)
	if len(d.pkts) != 3 {
		t.Fatalf("read %d, want 3", len(d.pkts))
	}
	for i := 0; i < 3; i++ {
		if !bytes.Equal(d.pkts[i], eth(byte(i+1), 40+i)) {
			t.Errorf("packet %d is not what slot %d held", i, i)
		}
		if !kernelOwns(r, uint32(i)) {
			t.Errorf("slot %d was not handed back", i)
		}
	}
	if r.head != 3 || r.packets.Load() != 3 {
		t.Errorf("head %d, packets %d, want 3 and 3", r.head, r.packets.Load())
	}
}

func TestSlotRingStopsAtASlotTheKernelStillOwns(t *testing.T) {
	r := newTestRing2(8)
	armSlot(t, r, -1, 0, noOffload(), slotFrame{data: eth(1, 20)})
	// Slot 1 is still the kernel's; slot 2 is ready. A reader that skipped
	// ahead would deliver out of order and then meet slot 1's packet later.
	armSlot(t, r, -1, 2, noOffload(), slotFrame{data: eth(3, 20)})
	if d := drain2(r, 8, 256, -1); len(d.pkts) != 1 {
		t.Fatalf("read %d, want 1", len(d.pkts))
	}
	if r.head != 1 {
		t.Errorf("head moved to %d past a slot the kernel owns", r.head)
	}
	if d := drain2(r, 8, 256, -1); len(d.pkts) != 0 {
		t.Errorf("read %d from a slot the kernel owns", len(d.pkts))
	}
}

func TestSlotRingBoundedReadStopsAtMax(t *testing.T) {
	r := newTestRing2(8)
	for i := uint32(0); i < 5; i++ {
		armSlot(t, r, -1, i, noOffload(), slotFrame{data: eth(byte(i), 20)})
	}
	if d := drain2(r, 2, 256, -1); len(d.pkts) != 2 {
		t.Fatalf("read %d, want 2", len(d.pkts))
	}
	if kernelOwns(r, 2) {
		t.Error("a slot past max was handed back unread")
	}
	if d := drain2(r, 8, 256, -1); len(d.pkts) != 3 || !bytes.Equal(d.pkts[0], eth(2, 20)) {
		t.Errorf("the second read returned %d packets, want the remaining 3 starting at the third", len(d.pkts))
	}
}

func TestSlotRingWrapsAtTheLastSlot(t *testing.T) {
	r := newTestRing2(4)
	r.head = 3
	armSlot(t, r, -1, 3, noOffload(), slotFrame{data: eth(1, 20)})
	armSlot(t, r, -1, 0, noOffload(), slotFrame{data: eth(2, 20)})
	d := drain2(r, 8, 256, -1)
	if len(d.pkts) != 2 || !bytes.Equal(d.pkts[1], eth(2, 20)) {
		t.Fatalf("read %d packets across the wrap, want 2 in order", len(d.pkts))
	}
	if r.head != 1 {
		t.Errorf("head is %d after wrapping, want 1", r.head)
	}
}

func TestSlotRingReinsertsStrippedVLANTag(t *testing.T) {
	for _, tc := range []struct {
		name       string
		tpid, want uint16
	}{
		{"802.1Q", 0x8100, 0x8100},
		{"802.1ad", 0x88a8, 0x88a8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newTestRing2(4)
			in := eth(7, 30)
			armSlot(t, r, -1, 0, noOffload(), slotFrame{data: in, tpid: tc.tpid, tci: 0x2064})
			d := drain2(r, 4, 256, -1)
			if len(d.pkts) != 1 {
				t.Fatalf("read %d, want 1", len(d.pkts))
			}
			want := append(append(append([]byte(nil), in[:12]...),
				byte(tc.want>>8), byte(tc.want), 0x20, 0x64), in[12:]...)
			if !bytes.Equal(d.pkts[0], want) {
				t.Errorf("got % x\nwant % x", d.pkts[0][:20], want[:20])
			}
		})
	}
	t.Run("missing TPID", func(t *testing.T) {
		// A kernel that says a tag was stripped and gives no TPID means
		// 802.1Q. tpid 0 in slotFrame means no tag, so forge the header.
		r := newTestRing2(4)
		armSlot(t, r, -1, 0, noOffload(), slotFrame{data: eth(7, 30)})
		h := r.hdr(0)
		h.tpStatus |= tpStatusVlanValid
		h.tpVlanTci = 5
		d := drain2(r, 4, 256, -1)
		if len(d.pkts) != 1 || d.pkts[0][12] != 0x81 || d.pkts[0][13] != 0x00 || d.pkts[0][15] != 5 {
			t.Errorf("a tag with no TPID was not restored as 802.1Q")
		}
	})
}

// Every length in a slot header is the kernel's word, and none of it is
// trusted: a forged one is counted and skipped, the reader does not fault, and
// the packet after it still arrives.
func TestSlotRingRejectsForgedHeaders(t *testing.T) {
	for _, tc := range []struct {
		name string
		vnet bool
		fr   slotFrame
	}{
		{"tp_mac inside the slot header", false, slotFrame{data: eth(1, 20), mac: 16}},
		{"tp_mac with no room for the virtio header", true, slotFrame{data: eth(1, 20), mac: 36}},
		{"tp_mac past the slot", false, slotFrame{data: eth(1, 20), mac: testSlotSize + 8}},
		{"tp_snaplen past the slot", false, slotFrame{data: eth(1, 20), snaplen: testSlotSize}},
		{"tp_snaplen that would wrap", false, slotFrame{data: eth(1, 20), snaplen: 0xfffffff0}},
		{"clipped: tp_snaplen below tp_len", false, slotFrame{data: eth(1, 20), tpLen: 9000}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newTestRing2(4)
			r.vnet = tc.vnet
			armSlot(t, r, -1, 0, noOffload(), tc.fr)
			armSlot(t, r, -1, 1, noOffload(), slotFrame{data: eth(2, 20)})
			d := drain2(r, 4, 256, -1)
			if len(d.pkts) != 1 || !bytes.Equal(d.pkts[0], eth(2, 20)) {
				t.Fatalf("read %d packets, want only the sound one after the forgery", len(d.pkts))
			}
			if r.oversize.Load() != 1 {
				t.Errorf("oversize = %d, want 1", r.oversize.Load())
			}
			if !kernelOwns(r, 0) {
				t.Error("the forged slot was never handed back, so the ring would stall on it")
			}
		})
	}
}

func TestSlotRingSkipsPacketTooBigForTheBuffer(t *testing.T) {
	r := newTestRing2(4)
	armSlot(t, r, -1, 0, noOffload(), slotFrame{data: eth(1, 20)})
	armSlot(t, r, -1, 1, noOffload(), slotFrame{data: eth(2, 1500)})
	armSlot(t, r, -1, 2, noOffload(), slotFrame{data: eth(3, 20)})
	d := drain2(r, 8, 256, -1)
	if len(d.pkts) != 2 {
		t.Fatalf("read %d, want the 2 that fit", len(d.pkts))
	}
	// As for the block ring: a skip must not shift which packet pairs with
	// which length.
	if !bytes.Equal(d.pkts[0], eth(1, 20)) || !bytes.Equal(d.pkts[1], eth(3, 20)) {
		t.Error("the skip shifted the pairing of packets and lengths")
	}
	if r.oversize.Load() != 1 || r.batchTooSmall.Load() != 0 {
		t.Errorf("oversize %d, batch_too_small %d, want 1 and 0", r.oversize.Load(), r.batchTooSmall.Load())
	}
}

// A tag that makes a packet one buffer too long is the packet's length, not
// the slot's: the fit is decided with the tag counted.
func TestSlotRingCountsTheTagWhenFitting(t *testing.T) {
	r := newTestRing2(4)
	in := eth(1, 86) // 100 bytes, 104 with the tag
	armSlot(t, r, -1, 0, noOffload(), slotFrame{data: in, tpid: 0x8100, tci: 9})
	if d := drain2(r, 4, 102, -1); len(d.pkts) != 0 || r.oversize.Load() != 1 {
		t.Errorf("a 104-byte tagged packet went into a 102-byte buffer")
	}
}

func TestSlotRingStopsWhenNoBufferIsOffered(t *testing.T) {
	r := newTestRing2(4)
	armSlot(t, r, -1, 0, noOffload(), slotFrame{data: eth(1, 20)})
	armSlot(t, r, -1, 1, noOffload(), slotFrame{data: eth(2, 20)})
	if d := drain2(r, 4, 256, 1); len(d.pkts) != 1 {
		t.Fatalf("read %d, want 1 before the pool ran dry", len(d.pkts))
	}
	if kernelOwns(r, 1) {
		t.Fatal("a slot was handed back with its packet still in it")
	}
	if d := drain2(r, 4, 256, -1); len(d.pkts) != 1 || !bytes.Equal(d.pkts[0], eth(2, 20)) {
		t.Error("the packet that waited for a buffer was not delivered by the next read")
	}
	if r.oversize.Load() != 0 {
		t.Errorf("waiting for a buffer was counted as a drop")
	}
}

func TestSlotRingReportsTimestamps(t *testing.T) {
	r := newTestRing2(4)
	armSlot(t, r, -1, 0, noOffload(), slotFrame{data: eth(1, 20), sec: 1700000000, nsec: 123456789})
	d := drain2(r, 4, 256, -1)
	if len(d.tss) != 1 || d.tss[0] != 1700000000*1e9+123456789 {
		t.Errorf("timestamp %v, want 1700000000.123456789 in nanoseconds", d.tss)
	}
}

func TestSlotRingChainsAPacketAcrossFrames(t *testing.T) {
	const bufLen = 100
	pkt := eth(1, 350) // more than three buffers' worth

	t.Run("chaining on", func(t *testing.T) {
		r := newTestRing2(4)
		r.chain = true
		armSlot(t, r, -1, 0, noOffload(), slotFrame{data: pkt})
		armSlot(t, r, -1, 1, noOffload(), slotFrame{data: eth(2, 20)})
		d := drain2(r, 8, bufLen, -1)
		if len(d.pkts) != 5 {
			t.Fatalf("read %d frames, want 4 of the chain and 1 after it", len(d.pkts))
		}
		var whole []byte
		for i := 0; i < 4; i++ {
			if d.cont[i] != (i < 3) {
				t.Errorf("frame %d: continued=%v", i, d.cont[i])
			}
			whole = append(whole, d.pkts[i]...)
		}
		if !bytes.Equal(whole, pkt) {
			t.Errorf("the chain concatenates to %d bytes, want the %d stored", len(whole), len(pkt))
		}
		if d.cont[4] || !bytes.Equal(d.pkts[4], eth(2, 20)) {
			t.Error("the packet after the chain is marked as part of it, or is not itself")
		}
	})
	t.Run("chaining on, with a tag", func(t *testing.T) {
		r := newTestRing2(4)
		r.chain = true
		armSlot(t, r, -1, 0, noOffload(), slotFrame{data: pkt, tpid: 0x8100, tci: 0x0abc})
		d := drain2(r, 8, bufLen, -1)
		var whole []byte
		for _, p := range d.pkts {
			whole = append(whole, p...)
		}
		want := append(append(append([]byte(nil), pkt[:12]...), 0x81, 0x00, 0x0a, 0xbc), pkt[12:]...)
		if !bytes.Equal(whole, want) {
			t.Errorf("a tagged chain concatenates to %d bytes, want %d with the tag at 12", len(whole), len(want))
		}
	})
	t.Run("chaining off", func(t *testing.T) {
		r := newTestRing2(4)
		armSlot(t, r, -1, 0, noOffload(), slotFrame{data: pkt})
		if d := drain2(r, 8, bufLen, -1); len(d.pkts) != 0 || r.oversize.Load() != 1 {
			t.Errorf("read %d frames with oversize %d, want 0 and 1", len(d.pkts), r.oversize.Load())
		}
	})
	t.Run("batch too small", func(t *testing.T) {
		// No call of this size will ever take the packet, so waiting would
		// stop the queue for good: it is dropped and says why.
		r := newTestRing2(4)
		r.chain = true
		armSlot(t, r, -1, 0, noOffload(), slotFrame{data: pkt})
		armSlot(t, r, -1, 1, noOffload(), slotFrame{data: eth(2, 20)})
		d := drain2(r, 3, bufLen, -1)
		if len(d.pkts) != 1 || !bytes.Equal(d.pkts[0], eth(2, 20)) {
			t.Fatalf("read %d frames, want only the packet after the one that cannot fit", len(d.pkts))
		}
		if r.batchTooSmall.Load() != 1 || r.oversize.Load() != 1 {
			t.Errorf("batch_too_small %d, oversize %d, want 1 and 1", r.batchTooSmall.Load(), r.oversize.Load())
		}
		if d.cont[0] {
			t.Error("the dropped chain left its mark on the next packet")
		}
	})
	t.Run("batch room runs out behind another packet", func(t *testing.T) {
		// The chain would fit an empty batch, so it waits for one.
		r := newTestRing2(4)
		r.chain = true
		armSlot(t, r, -1, 0, noOffload(), slotFrame{data: eth(2, 20)})
		armSlot(t, r, -1, 1, noOffload(), slotFrame{data: pkt})
		if d := drain2(r, 4, bufLen, -1); len(d.pkts) != 1 {
			t.Fatalf("read %d frames, want the first packet alone", len(d.pkts))
		}
		if kernelOwns(r, 1) || r.oversize.Load() != 0 {
			t.Fatal("a chain that only had to wait for batch room was dropped")
		}
		if d := drain2(r, 4, bufLen, -1); len(d.pkts) != 4 {
			t.Errorf("the next read returned %d frames, want the chain of 4", len(d.pkts))
		}
	})
	t.Run("frames run out part way", func(t *testing.T) {
		r := newTestRing2(4)
		r.chain = true
		armSlot(t, r, -1, 0, noOffload(), slotFrame{data: pkt})
		if d := drain2(r, 8, bufLen, 2); len(d.pkts) != 0 {
			t.Fatalf("read %d frames of a packet that could not be finished", len(d.pkts))
		}
		if kernelOwns(r, 0) {
			t.Fatal("a half-placed packet was released")
		}
		if d := drain2(r, 8, bufLen, -1); len(d.pkts) != 4 {
			t.Errorf("the next read returned %d frames, want 4", len(d.pkts))
		}
	})
}

func TestSlotRingReportsOffload(t *testing.T) {
	want := packetio.Offload{
		Flags:     packetio.OffloadNeedsCsum,
		GSOType:   packetio.OffloadGSOTCPv4,
		HdrLen:    54,
		GSOSize:   1448,
		CsumStart: 34,
		CsumOff:   16,
	}
	t.Run("in the slot", func(t *testing.T) {
		r := newTestRing2(4)
		r.vnet = true
		armSlot(t, r, -1, 0, want, slotFrame{data: eth(1, 100)})
		d := drain2(r, 4, 256, -1)
		if len(d.offs) != 1 || d.offs[0] != want {
			t.Errorf("offload %+v, want %+v", d.offs, want)
		}
	})
	t.Run("shifted past a restored tag", func(t *testing.T) {
		r := newTestRing2(4)
		r.vnet = true
		armSlot(t, r, -1, 0, want, slotFrame{data: eth(1, 100), tpid: 0x8100, tci: 1})
		d := drain2(r, 4, 256, -1)
		shifted := want
		shifted.CsumStart += 4
		shifted.HdrLen += 4
		if len(d.offs) != 1 || d.offs[0] != shifted {
			t.Errorf("offload %+v, want %+v", d.offs, shifted)
		}
	})
	t.Run("none without a virtio header", func(t *testing.T) {
		r := newTestRing2(4)
		armSlot(t, r, -1, 0, want, slotFrame{data: eth(1, 100)})
		d := drain2(r, 4, 256, -1)
		if len(d.offs) != 1 || d.offs[0] != (packetio.Offload{}) {
			t.Errorf("a ring without PACKET_VNET_HDR reported %+v", d.offs)
		}
	})
}

// A packet too big for its slot is on the socket queue, whole. It arrives in
// its place in the order, complete, at the cost of one recvfrom.
func TestSlotRingTakesABigPacketFromTheSocketQueue(t *testing.T) {
	r, peer := queueRing2(t, 8)
	big := eth(9, 40000)
	armSlot(t, r, peer, 0, noOffload(), slotFrame{data: eth(1, 20)})
	armSlot(t, r, peer, 1, noOffload(), slotFrame{data: big, queued: true})
	armSlot(t, r, peer, 2, noOffload(), slotFrame{data: eth(3, 20)})
	d := drain2(r, 8, 65536, -1)
	if len(d.pkts) != 3 {
		t.Fatalf("read %d, want 3", len(d.pkts))
	}
	if !bytes.Equal(d.pkts[0], eth(1, 20)) || !bytes.Equal(d.pkts[1], big) || !bytes.Equal(d.pkts[2], eth(3, 20)) {
		t.Error("the queued packet is not whole, or not in its place in the order")
	}
	c := r.counters()
	if c.copies != 1 || c.mismatch != 0 || c.oversize != 0 {
		t.Errorf("socket_copies %d, copy_mismatch %d, oversize %d, want 1, 0, 0", c.copies, c.mismatch, c.oversize)
	}
	if !kernelOwns(r, 1) {
		t.Error("the flagged slot was not handed back")
	}
}

// The kernel strips the tag from a queued packet too, and reports it in the
// slot header only. And the virtio header comes at the front of what recvfrom
// returns, not in the slot.
func TestSlotRingQueuedPacketKeepsItsTagAndOffload(t *testing.T) {
	r, peer := queueRing2(t, 8)
	r.vnet = true
	o := packetio.Offload{
		Flags:     packetio.OffloadNeedsCsum,
		GSOType:   packetio.OffloadGSOTCPv4,
		HdrLen:    54,
		GSOSize:   1448,
		CsumStart: 34,
		CsumOff:   16,
	}
	big := eth(9, 30000)
	armSlot(t, r, peer, 0, o, slotFrame{data: big, queued: true, tpid: 0x8100, tci: 0x0064})
	d := drain2(r, 8, 65536, -1)
	if len(d.pkts) != 1 {
		t.Fatalf("read %d, want 1", len(d.pkts))
	}
	want := append(append(append([]byte(nil), big[:12]...), 0x81, 0x00, 0x00, 0x64), big[12:]...)
	if !bytes.Equal(d.pkts[0], want) {
		t.Errorf("got %d bytes, want %d with the tag restored at 12", len(d.pkts[0]), len(want))
	}
	o.CsumStart += 4
	o.HdrLen += 4
	if d.offs[0] != o {
		t.Errorf("offload %+v, want %+v", d.offs[0], o)
	}
	if c := r.counters(); c.mismatch != 0 {
		t.Errorf("copy_mismatch %d for a packet of exactly the length its slot gave", c.mismatch)
	}
}

// The queue has one packet per flagged slot. A reader that took one, found no
// buffer for it and took another on its next call would be a packet ahead of
// the ring from then on, delivering every later super-frame as its neighbour.
func TestSlotRingQueuedPacketWaitsWithoutReadingTheQueueAgain(t *testing.T) {
	r, peer := queueRing2(t, 8)
	first, second := eth(1, 30000), eth(2, 31000)
	armSlot(t, r, peer, 0, noOffload(), slotFrame{data: first, queued: true})
	armSlot(t, r, peer, 1, noOffload(), slotFrame{data: second, queued: true})

	for try := 0; try < 3; try++ {
		if d := drain2(r, 8, 65536, 0); len(d.pkts) != 0 {
			t.Fatalf("read %d packets with no buffer to put them in", len(d.pkts))
		}
	}
	if c := r.counters(); c.copies != 1 {
		t.Fatalf("the queue was read %d times while one packet waited for a buffer, want once", c.copies)
	}
	if kernelOwns(r, 0) {
		t.Fatal("the slot of a packet still waiting was handed back")
	}
	d := drain2(r, 8, 65536, -1)
	if len(d.pkts) != 2 || !bytes.Equal(d.pkts[0], first) || !bytes.Equal(d.pkts[1], second) {
		t.Fatalf("read %d packets, want both, each in its own slot's place", len(d.pkts))
	}
	if c := r.counters(); c.copies != 2 || c.mismatch != 0 {
		t.Errorf("socket_copies %d, copy_mismatch %d, want 2 and 0", c.copies, c.mismatch)
	}
}

// A queued packet laid across small frames, which is how a forwarder with
// 2 KB buffers receives a super-frame.
func TestSlotRingChainsAQueuedPacket(t *testing.T) {
	r, peer := queueRing2(t, 8)
	r.chain = true
	big := eth(9, 20000)
	armSlot(t, r, peer, 0, noOffload(), slotFrame{data: big, queued: true})
	d := drain2(r, 64, 1984, -1)
	var whole []byte
	for i, p := range d.pkts {
		if d.cont[i] != (i < len(d.pkts)-1) {
			t.Errorf("frame %d of %d: continued=%v", i, len(d.pkts), d.cont[i])
		}
		whole = append(whole, p...)
	}
	if !bytes.Equal(whole, big) {
		t.Errorf("the chain concatenates to %d bytes, want %d", len(whole), len(big))
	}
	// And one that needs more frames than the batch has: dropped, counted,
	// and the packet taken off the queue so the next flagged slot gets its own.
	next := eth(8, 3000)
	armSlot(t, r, peer, 1, noOffload(), slotFrame{data: big, queued: true})
	armSlot(t, r, peer, 2, noOffload(), slotFrame{data: next, queued: true})
	d = drain2(r, 4, 1984, -1)
	whole = whole[:0]
	for _, p := range d.pkts {
		whole = append(whole, p...)
	}
	if !bytes.Equal(whole, next) {
		t.Errorf("after a queued packet too big for the batch, the next one came back as %d bytes, want its own %d",
			len(whole), len(next))
	}
	if c := r.counters(); c.batchTooSmall != 1 || c.copies != 3 {
		t.Errorf("batch_too_small %d, socket_copies %d, want 1 and 3", c.batchTooSmall, c.copies)
	}
}

// What must never happen, and what the reader does if it does: the counter
// says so, nothing faults, and the ring keeps moving.
func TestSlotRingCountsAQueueOutOfStep(t *testing.T) {
	t.Run("flagged slot, empty queue", func(t *testing.T) {
		r, peer := queueRing2(t, 8)
		armSlot(t, r, peer, 0, noOffload(), slotFrame{data: eth(1, 20)})
		r.hdr(0).tpStatus |= tpStatusCopy
		armSlot(t, r, peer, 1, noOffload(), slotFrame{data: eth(2, 20)})
		d := drain2(r, 8, 256, -1)
		if len(d.pkts) != 1 || !bytes.Equal(d.pkts[0], eth(2, 20)) {
			t.Fatalf("read %d packets, want only the one that was really there", len(d.pkts))
		}
		if c := r.counters(); c.mismatch != 1 || c.oversize != 1 || c.copies != 0 {
			t.Errorf("copy_mismatch %d, oversize %d, socket_copies %d, want 1, 1, 0", c.mismatch, c.oversize, c.copies)
		}
	})
	t.Run("length differs from the slot's", func(t *testing.T) {
		r, peer := queueRing2(t, 8)
		armSlot(t, r, peer, 0, noOffload(), slotFrame{data: eth(1, 5000), queued: true, tpLen: 7000})
		d := drain2(r, 8, 65536, -1)
		if len(d.pkts) != 1 {
			t.Fatalf("read %d, want the packet the queue held", len(d.pkts))
		}
		if c := r.counters(); c.mismatch != 1 {
			t.Errorf("copy_mismatch %d, want 1", c.mismatch)
		}
	})
	t.Run("bigger than the landing buffer", func(t *testing.T) {
		r, peer := queueRing2(t, 8)
		r.land = make([]byte, 4096)
		armSlot(t, r, peer, 0, noOffload(), slotFrame{data: eth(1, 9000), queued: true})
		armSlot(t, r, peer, 1, noOffload(), slotFrame{data: eth(2, 3000), queued: true})
		d := drain2(r, 8, 65536, -1)
		if len(d.pkts) != 1 || !bytes.Equal(d.pkts[0], eth(2, 3000)) {
			t.Fatalf("read %d packets, want the one that fits and never a cut one", len(d.pkts))
		}
		if c := r.counters(); c.oversize != 1 || c.copies != 2 {
			t.Errorf("oversize %d, socket_copies %d, want 1 and 2", c.oversize, c.copies)
		}
	})
	t.Run("no socket at all", func(t *testing.T) {
		r := newTestRing2(4)
		armSlot(t, r, -1, 0, noOffload(), slotFrame{data: eth(1, 20)})
		r.hdr(0).tpStatus |= tpStatusCopy
		if d := drain2(r, 8, 256, -1); len(d.pkts) != 0 {
			t.Fatalf("read %d packets from a flagged slot with nothing behind it", len(d.pkts))
		}
		if !kernelOwns(r, 0) {
			t.Error("the slot was not handed back")
		}
	})
}

func TestSlotRingReadyAndWaiting(t *testing.T) {
	r, peer := queueRing2(t, 64)
	if r.ready() != 0 || r.waiting(1) {
		t.Fatal("an empty ring reports packets")
	}
	armSlot(t, r, peer, 0, noOffload(), slotFrame{data: eth(1, 20)})
	if r.ready() != 1 || !r.waiting(1) || !r.waiting(0) || !r.waiting(-3) {
		t.Error("one packet is not reported as one packet waiting")
	}
	if r.waiting(2) || r.waiting(16) {
		t.Error("one packet is reported as a batch")
	}
	for i := uint32(1); i < 16; i++ {
		armSlot(t, r, peer, i, noOffload(), slotFrame{data: eth(1, 20)})
	}
	if !r.waiting(16) || r.waiting(17) {
		t.Error("16 packets: waiting(16) must be true and waiting(17) false")
	}
	if r.ready() != 16 {
		t.Errorf("ready() = %d, want 16", r.ready())
	}
	for i := uint32(16); i < 48; i++ {
		armSlot(t, r, peer, i, noOffload(), slotFrame{data: eth(1, 20)})
	}
	if got := r.ready(); got != rxFramesPerBlock {
		t.Errorf("ready() = %d with 48 waiting, want it to stop counting at %d", got, rxFramesPerBlock)
	}

	t.Run("a queued packet is a batch", func(t *testing.T) {
		r, peer := queueRing2(t, 8)
		armSlot(t, r, peer, 0, noOffload(), slotFrame{data: eth(1, 9000), queued: true})
		if !r.waiting(16) {
			t.Error("a super-frame at the head is not reported as a batch")
		}
	})
	t.Run("across the wrap", func(t *testing.T) {
		r := newTestRing2(8)
		r.head = 6
		for _, i := range []uint32{6, 7, 0, 1} {
			armSlot(t, r, -1, i, noOffload(), slotFrame{data: eth(1, 20)})
		}
		if !r.waiting(4) || r.waiting(5) || r.ready() != 4 {
			t.Errorf("waiting(4)=%v waiting(5)=%v ready()=%d, want true, false, 4",
				r.waiting(4), r.waiting(5), r.ready())
		}
	})
	t.Run("more than the ring holds", func(t *testing.T) {
		r := newTestRing2(4)
		for i := uint32(0); i < 4; i++ {
			armSlot(t, r, -1, i, noOffload(), slotFrame{data: eth(1, 20)})
		}
		if !r.waiting(1 << 20) {
			t.Error("a full ring is not a batch of however many were asked for")
		}
	})
	t.Run("unmapped", func(t *testing.T) {
		r := newTestRing2(4)
		armSlot(t, r, -1, 0, noOffload(), slotFrame{data: eth(1, 20)})
		r.mem = nil
		if r.ready() != 0 || r.waiting(1) {
			t.Error("a closed ring reports packets")
		}
	})
}

// The block ring answers the same questions, from the block it is on.
func TestBlockRingReadyAndWaiting(t *testing.T) {
	r := newTestRing(4)
	if r.ready() != 0 || r.waiting(1) {
		t.Fatal("an empty ring reports packets")
	}
	armBlock(t, r, 0, 0,
		ringFrame{data: eth(1, 20)}, ringFrame{data: eth(2, 20)}, ringFrame{data: eth(3, 20)})
	if r.ready() != 3 || !r.waiting(1) || !r.waiting(3) || r.waiting(4) {
		t.Errorf("ready()=%d waiting(3)=%v waiting(4)=%v, want 3, true, false",
			r.ready(), r.waiting(3), r.waiting(4))
	}
	if _, n := drain(r, 1, 256); n != 1 {
		t.Fatalf("read %d, want 1", n)
	}
	if r.ready() != 2 || !r.waiting(2) || r.waiting(3) {
		t.Errorf("after reading one of three: ready()=%d, want 2", r.ready())
	}
}
