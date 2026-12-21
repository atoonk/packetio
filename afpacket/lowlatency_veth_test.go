//go:build linux

package afpacket

import (
	"bytes"
	"encoding/binary"
	"os/exec"
	"sort"
	"testing"
	"time"

	"github.com/atoonk/packetio"
	"golang.org/x/sys/unix"
)

// WithLowLatency against the real kernel, on a veth pair. tpacket2_test.go
// walks the reader over a ring it laid out itself; these are the only tests
// that show the kernel lays it out that way, and that the socket queue and the
// ring stay in step when the kernel is the one writing both.

// sendFrames transmits frames from name's far end and fails the test if the
// kernel did not take them all.
func sendFrames(t *testing.T, tx *Device, frames ...[]byte) {
	t.Helper()
	q := tx.TxQueue(0)
	for off := 0; off < len(frames); {
		n, err := q.SendFunc(min(len(frames)-off, 64), func(i int, buf []byte) int {
			return copy(buf, frames[off+i])
		})
		if err != nil {
			t.Fatalf("send: %v", err)
		}
		if n == 0 {
			t.Fatalf("the kernel took %d of %d frames (errno %d)", off, len(frames), tx.Tx(0).LastErrno())
		}
		off += n
		q.Complete(1 << 20)
	}
}

// collect receives until want of this test's frames have arrived or the time
// is up, and returns copies of them in arrival order.
func collect(t *testing.T, rxq *RxQueue, want int, d time.Duration) [][]byte {
	t.Helper()
	var got [][]byte
	deadline := time.Now().Add(d)
	for len(got) < want && time.Now().Before(deadline) {
		if _, err := rxq.Poll(100 * time.Millisecond); err != nil {
			t.Fatalf("poll: %v", err)
		}
		descs := rxq.Receive(64)
		for _, d := range descs {
			if f := rxq.Region().Frame(d); ours(f) {
				got = append(got, append([]byte(nil), f...))
			}
		}
		rxq.Recycle(descs)
	}
	return got
}

func backend(t *testing.T, q *RxQueue, key string) uint64 {
	t.Helper()
	st, err := q.Stats()
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	v, ok := st.Backend[key]
	if !ok {
		t.Fatalf("stats have no %q", key)
	}
	return v
}

func setMTU(t *testing.T, mtu string, names ...string) {
	t.Helper()
	for _, n := range names {
		if out, err := exec.Command("ip", "link", "set", n, "mtu", mtu).CombinedOutput(); err != nil {
			t.Skipf("cannot set the MTU of %s: %v: %s", n, err, out)
		}
	}
}

func TestVethLowLatencySendAndReceive(t *testing.T) {
	needRoot(t)
	a, b := vethPair(t)
	rx, err := Open(b, WithTxQueues(0), WithRxQueues(1), WithPromiscuous(), WithLowLatency())
	if err != nil {
		t.Fatalf("open receiver on %s: %v", b, err)
	}
	defer rx.Close()
	tx, err := Open(a, WithTxQueues(1), WithRxQueues(0))
	if err != nil {
		t.Fatalf("open sender on %s: %v", a, err)
	}
	defer tx.Close()

	// The socket really is the other ring. (The copy threshold cannot be read
	// back: the kernel has no getsockopt for it. TestVethLowLatencySuperFrame
	// is what shows it is on.)
	rxq := rx.Rx(0)
	if v, err := unix.GetsockoptInt(rxq.fd, unix.SOL_PACKET, packetVersion); err != nil || v != tpacketV2 {
		t.Fatalf("PACKET_VERSION is %d (%v), want %d", v, err, tpacketV2)
	}
	r := rx.rings[0].(*ring2)
	if r.slotSize != 2048 || r.slots != 2048 {
		t.Fatalf("%d slots of %d at an MTU of 1500, want 2048 of 2048", r.slots, r.slotSize)
	}

	// Every size up to the largest the link carries, so the small ones and
	// the one that only just fits a slot are both here.
	sizes := []int{60, 61, 100, 590, 1024, 1513, 1514}
	var want [][]byte
	for i := 0; i < 70; i++ {
		want = append(want, frame(byte(i), sizes[i%len(sizes)]))
	}
	sendFrames(t, tx, want...)
	got := collect(t, rxq, len(want), 3*time.Second)
	if len(got) != len(want) {
		t.Fatalf("received %d of %d frames", len(got), len(want))
	}
	for i := range want {
		if !bytes.Equal(got[i], want[i]) {
			t.Fatalf("frame %d differs: got %d bytes, want %d", i, len(got[i]), len(want[i]))
		}
	}
	// A full-size frame fits its slot: none of these took the system call.
	if n := backend(t, rxq, "socket_copies"); n != 0 {
		t.Errorf("socket_copies is %d for frames no larger than the MTU", n)
	}
	if n := backend(t, rxq, "copy_mismatch"); n != 0 {
		t.Errorf("copy_mismatch is %d", n)
	}
	st, _ := rxq.Stats()
	if st.Packets < uint64(len(want)) || st.Dropped != 0 || st.Errors != 0 {
		t.Errorf("stats: %d packets, %d dropped, %d errors after %d clean frames",
			st.Packets, st.Dropped, st.Errors, len(want))
	}
}

// Where the kernel starts a packet in a slot decides how large a packet fits
// one, and so whether the slot size picked for an MTU is big enough. The
// comments in tpacket2.go give 66 and 76; this is the kernel saying so.
func TestVethSlotPacketOffset(t *testing.T) {
	needRoot(t)
	for _, tc := range []struct {
		name string
		opts []Option
		want uint16
	}{
		{"plain", nil, 66},
		{"with a virtio header", []Option{WithGSO(), WithFrames(64)}, 76},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := vethPair(t)
			opts := append([]Option{WithTxQueues(0), WithRxQueues(1), WithPromiscuous(), WithLowLatency()}, tc.opts...)
			rx, err := Open(b, opts...)
			if err != nil {
				t.Skipf("open receiver: %v", err)
			}
			defer rx.Close()
			tx, err := Open(a, WithTxQueues(1), WithRxQueues(0))
			if err != nil {
				t.Fatalf("open sender: %v", err)
			}
			defer tx.Close()

			r := rx.rings[0].(*ring2)
			sendFrames(t, tx, frame(1, 1514))
			deadline := time.Now().Add(2 * time.Second)
			for r.hdr(r.head).tpStatus&tpStatusUser == 0 {
				if time.Now().After(deadline) {
					t.Skip("nothing arrived on the veth pair")
				}
				time.Sleep(time.Millisecond)
			}
			h := r.hdr(r.head)
			if h.tpStatus&tpStatusCopy != 0 || h.tpSnaplen != h.tpLen {
				t.Errorf("a %d-byte frame did not fit a %d-byte slot: status %#x, %d of %d bytes stored",
					h.tpLen, r.slotSize, h.tpStatus, h.tpSnaplen, h.tpLen)
			}
			if h.tpMac != tc.want {
				t.Errorf("the kernel put the packet at %d, the comments in tpacket2.go say %d", h.tpMac, tc.want)
			}
		})
	}
}

// The point of the mode. A lone packet wakes its reader when it arrives, not
// when a timer next looks at the ring. The default ring is measured beside it
// so the claim is a comparison made on this machine, not a number that holds
// on a quiet one only.
func TestVethLowLatencyWakesForOnePacket(t *testing.T) {
	needRoot(t)
	measure := func(t *testing.T, opts ...Option) time.Duration {
		a, b := vethPair(t)
		rx, err := Open(b, append([]Option{WithTxQueues(0), WithRxQueues(1), WithPromiscuous()}, opts...)...)
		if err != nil {
			t.Fatalf("open receiver: %v", err)
		}
		defer rx.Close()
		tx, err := Open(a, WithTxQueues(1), WithRxQueues(0))
		if err != nil {
			t.Fatalf("open sender: %v", err)
		}
		defer tx.Close()
		rxq := rx.Rx(0)
		// Whatever the link said when it came up is not what is timed.
		collect(t, rxq, 1, 50*time.Millisecond)

		const rounds = 41
		var waits []time.Duration
		for i := 0; i < rounds; i++ {
			woke := make(chan time.Time, 1)
			go func() {
				rxq.Poll(time.Second)
				woke <- time.Now()
			}()
			time.Sleep(3 * time.Millisecond) // let it reach poll(2)
			start := time.Now()
			sendFrames(t, tx, frame(byte(i), 100))
			at := <-woke
			if ds := rxq.Receive(8); len(ds) > 0 {
				waits = append(waits, at.Sub(start))
				rxq.Recycle(ds)
			}
		}
		if len(waits) < rounds/2 {
			t.Skipf("only %d of %d packets arrived", len(waits), rounds)
		}
		sort.Slice(waits, func(i, j int) bool { return waits[i] < waits[j] })
		return waits[len(waits)/2]
	}
	// A subtest each, so the first pair is gone before the second is made.
	var low, def time.Duration
	t.Run("low latency", func(t *testing.T) { low = measure(t, WithLowLatency()) })
	t.Run("default ring", func(t *testing.T) { def = measure(t) })
	if low == 0 || def == 0 {
		t.Skip("one of the two could not be measured")
	}
	t.Logf("send to wake, median of 41: %v with WithLowLatency, %v without", low, def)
	// The default waits for the retire timer, a millisecond or a scheduler
	// tick, whichever is longer; a loaded machine adds the same delay to both.
	if low > 500*time.Microsecond && low > def/2 {
		t.Errorf("a lone packet took %v to wake its reader (the default ring: %v)", low, def)
	}
}

// A super-frame is far larger than a slot. It has to arrive whole, in its
// place between the packets around it, with the segmentation request the
// sender attached, and it has to have come through the socket queue.
func TestVethLowLatencySuperFrame(t *testing.T) {
	needRoot(t)
	for _, tc := range []struct {
		name  string
		opts  []Option
		chain bool
	}{
		{"one frame", []Option{WithGSO(), WithFrames(64)}, false},
		{"chained across small frames", []Option{WithGSO(), WithMultiBuffer(), WithFrameSize(2048), WithFrames(512)}, true},
	} {
		// A link that went down leaves ENETDOWN pending on the socket, and
		// the receive of the first super-frame after it came back consumed
		// it instead of the packet: the slot was released without its
		// packet and the queue ran one ahead of the ring for good. So each
		// shape runs on a link that never went down, on one that went down
		// and came back, and on one opened down.
		for _, start := range []string{"up", "flapped", "opened down"} {
			t.Run(tc.name+"/"+start, func(t *testing.T) {
				a, b := vethPair(t)
				opts := append([]Option{WithTxQueues(0), WithRxQueues(1), WithPromiscuous(), WithLowLatency()}, tc.opts...)
				if start == "opened down" {
					setLink(t, b, "down")
					opts = append(opts, WithAllowDown())
				}
				rx, err := Open(b, opts...)
				if err != nil {
					t.Skipf("GSO receive unavailable here: %v", err)
				}
				defer rx.Close()
				tx, err := Open(a, WithTxQueues(1), WithRxQueues(0), WithGSO(), WithFrames(64))
				if err != nil {
					t.Skipf("GSO transmit unavailable here: %v", err)
				}
				defer tx.Close()
				switch start {
				case "flapped":
					setLink(t, b, "down")
					setLink(t, b, "up")
					time.Sleep(50 * time.Millisecond)
				case "opened down":
					setLink(t, b, "up")
					time.Sleep(50 * time.Millisecond)
				}

				// small, super, small, super, small: order across the two paths
				// is what a reader that mishandles the queue gets wrong first.
				const supers = 6
				big := make([][]byte, supers)
				q := tx.TxQueue(0)
				otx := q.(packetio.OffloadTransmitter)
				var sentOff packetio.Offload
				for i := 0; i < supers; i++ {
					seg, hdrLen, csumStart, csumOff := tcpSegment(20000 + 1448*i)
					seg[54] = byte(i) // tell them apart
					big[i] = seg
					sentOff = packetio.Offload{
						Flags:     packetio.OffloadNeedsCsum,
						GSOType:   packetio.OffloadGSOTCPv4,
						GSOSize:   1448,
						HdrLen:    uint16(hdrLen),
						CsumStart: uint16(csumStart),
						CsumOff:   uint16(csumOff),
					}
					sendFrames(t, tx, frame(byte(i), 200))
					descs := q.Alloc(1)
					if len(descs) != 1 {
						t.Fatalf("no transmit frame")
					}
					descs[0].Len = uint32(copy(q.Region().Writable(descs[0]), seg))
					if n, err := otx.TransmitOffload(descs, []packetio.Offload{sentOff}); err != nil || n != 1 {
						t.Fatalf("super-frame %d: sent %d: %v (errno %d)", i, n, err, tx.Tx(0).LastErrno())
					}
					q.Complete(1 << 20)
				}

				rxq := rx.Rx(0)
				var orx packetio.OffloadReceiver = rxq
				type pkt struct {
					data []byte
					off  packetio.Offload
				}
				var got []pkt
				var cur []byte
				var curOff packetio.Offload
				frames := 0
				deadline := time.Now().Add(3 * time.Second)
				for len(got) < 2*supers && time.Now().Before(deadline) {
					if _, err := rxq.Poll(100 * time.Millisecond); err != nil {
						t.Fatalf("poll: %v", err)
					}
					ds, offs := orx.ReceiveOffload(64)
					frames += len(ds)
					for i, d := range ds {
						if cur == nil {
							curOff = offs[i]
						}
						cur = append(cur, rxq.Region().Frame(d)...)
						if d.Options&packetio.OptContinued != 0 {
							continue
						}
						if ours(cur) {
							got = append(got, pkt{cur, curOff})
						}
						cur = nil
					}
					rxq.Recycle(ds)
					rxq.Fill(rxq.NumFreeFillSlots())
				}
				if len(got) != 2*supers {
					st, _ := rxq.Stats()
					t.Fatalf("received %d of %d packets (%+v)", len(got), 2*supers, st)
				}
				for i := 0; i < supers; i++ {
					if small := got[2*i]; !bytes.Equal(small.data, frame(byte(i), 200)) {
						t.Fatalf("packet %d is %d bytes, want the 200-byte frame sent before super-frame %d",
							2*i, len(small.data), i)
					}
					s := got[2*i+1]
					if !bytes.Equal(s.data, big[i]) {
						t.Fatalf("super-frame %d arrived as %d bytes, want the %d sent, byte for byte",
							i, len(s.data), len(big[i]))
					}
					if !s.off.Segmented() || s.off.GSOSize != 1448 || s.off.HdrLen != sentOff.HdrLen ||
						s.off.CsumStart != sentOff.CsumStart || s.off.CsumOff != sentOff.CsumOff {
						t.Errorf("super-frame %d: offload %+v, sent with %+v", i, s.off, sentOff)
					}
				}
				if n := backend(t, rxq, "socket_copies"); n != supers {
					t.Errorf("socket_copies is %d after %d super-frames", n, supers)
				}
				if n := backend(t, rxq, "copy_mismatch"); n != 0 {
					t.Errorf("copy_mismatch is %d", n)
				}
				if st, _ := rxq.Stats(); st.Packets != uint64(frames) {
					t.Errorf("Stats().Packets is %d after %d frames were received", st.Packets, frames)
				}
				if n := backend(t, rxq, "oversize"); n != 0 {
					t.Errorf("oversize is %d: a super-frame was dropped", n)
				}
			})
		}
	}
}

// The slot is sized for the MTU the interface had when it was opened.
func TestVethLowLatencyJumbo(t *testing.T) {
	needRoot(t)
	const n, size = 8, 9014
	run := func(t *testing.T, mtuAtOpen string, wantSlot uint32, wantCopies uint64) {
		a, b := vethPair(t)
		setMTU(t, mtuAtOpen, a, b)
		rx, err := Open(b, WithTxQueues(0), WithRxQueues(1), WithPromiscuous(),
			WithFrameSize(16384), WithLowLatency())
		if err != nil {
			t.Fatalf("open receiver on %s: %v", b, err)
		}
		defer rx.Close()
		setMTU(t, "9000", a, b)
		tx, err := Open(a, WithTxQueues(1), WithRxQueues(0), WithFrameSize(16384))
		if err != nil {
			t.Fatalf("open sender on %s: %v", a, err)
		}
		defer tx.Close()
		if got := rx.rings[0].(*ring2).slotSize; got != wantSlot {
			t.Fatalf("slots are %d bytes for an MTU of %s at open, want %d", got, mtuAtOpen, wantSlot)
		}

		var want [][]byte
		for i := 0; i < n; i++ {
			want = append(want, frame(byte(i), size), frame(byte(i), 80))
		}
		sendFrames(t, tx, want...)
		rxq := rx.Rx(0)
		got := collect(t, rxq, len(want), 3*time.Second)
		if len(got) != len(want) {
			t.Fatalf("received %d of %d frames (oversize %d)", len(got), len(want), backend(t, rxq, "oversize"))
		}
		for i := range want {
			if !bytes.Equal(got[i], want[i]) {
				t.Fatalf("frame %d differs: got %d bytes, want %d", i, len(got[i]), len(want[i]))
			}
		}
		if c := backend(t, rxq, "socket_copies"); c != wantCopies {
			t.Errorf("socket_copies is %d, want %d", c, wantCopies)
		}
		if c := backend(t, rxq, "copy_mismatch"); c != 0 {
			t.Errorf("copy_mismatch is %d", c)
		}
	}
	// Opened at 9000, a jumbo frame fits its slot.
	t.Run("MTU 9000 at open", func(t *testing.T) { run(t, "9000", 16384, 0) })
	// Raised afterwards, every jumbo frame costs the system call, and still
	// arrives whole: slower, never wrong.
	t.Run("MTU raised after open", func(t *testing.T) { run(t, "1500", 2048, n) })
}

// The kernel strips an 802.1Q tag before a packet socket sees the packet and
// reports it beside the packet instead. Both rings put it back, and for a
// packet that came through the socket queue the tag is in the slot header and
// the bytes are not, which is the one place the two have to be joined up.
func TestVethVLANTagIsRestored(t *testing.T) {
	needRoot(t)
	tagged := func(seq byte, n int) []byte {
		f := frame(seq, n-4)
		out := append(append(append([]byte(nil), f[:12]...), 0x81, 0x00, 0x00, 0x64), f[12:]...)
		return out
	}
	for _, tc := range []struct {
		name string
		opts []Option
	}{
		{"default ring", nil},
		{"low latency", []Option{WithLowLatency()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := vethPair(t)
			opts := append([]Option{WithTxQueues(0), WithRxQueues(1), WithPromiscuous(), WithFrameSize(16384)}, tc.opts...)
			rx, err := Open(b, opts...)
			if err != nil {
				t.Fatalf("open receiver: %v", err)
			}
			defer rx.Close()
			// Raised after the open, so under WithLowLatency the large frame
			// below goes through the socket queue.
			setMTU(t, "9000", a, b)
			tx, err := Open(a, WithTxQueues(1), WithRxQueues(0), WithFrameSize(16384))
			if err != nil {
				t.Fatalf("open sender: %v", err)
			}
			defer tx.Close()

			want := [][]byte{tagged(1, 200), tagged(2, 6000), frame(3, 200), tagged(4, 1518)}
			sendFrames(t, tx, want...)
			rxq := rx.Rx(0)
			got := collect(t, rxq, len(want), 3*time.Second)
			if len(got) != len(want) {
				t.Fatalf("received %d of %d frames", len(got), len(want))
			}
			for i := range want {
				if !bytes.Equal(got[i], want[i]) {
					t.Errorf("frame %d: got %d bytes starting % x, want %d starting % x",
						i, len(got[i]), got[i][:18], len(want[i]), want[i][:18])
				}
			}
			if len(tc.opts) > 0 {
				if c := backend(t, rxq, "socket_copies"); c != 1 {
					t.Errorf("socket_copies is %d, want 1 for the one frame larger than a slot", c)
				}
			}
		})
	}
}

// The property everything rests on: the socket queue holds exactly one packet
// for every flagged slot, in the same order, whatever else is going on. Here
// the ring fills, the socket buffer fills, and packets of both kinds are lost
// by the thousand while nobody reads. Whatever does come out afterwards has to
// be a packet that was sent, whole, and the queue must still be in step.
func TestVethLowLatencyQueueStaysInStepUnderOverflow(t *testing.T) {
	needRoot(t)
	a, b := vethPair(t)
	// A small socket buffer, so the queue fills well before the ring does and
	// the kernel has to clip.
	rx, err := Open(b, WithTxQueues(0), WithRxQueues(1), WithPromiscuous(),
		WithFrameSize(16384), WithFrames(512), WithSocketBuffer(256<<10), WithLowLatency())
	if err != nil {
		t.Fatalf("open receiver: %v", err)
	}
	defer rx.Close()
	setMTU(t, "9000", a, b)
	tx, err := Open(a, WithTxQueues(1), WithRxQueues(0), WithFrameSize(16384), WithFrames(512))
	if err != nil {
		t.Fatalf("open sender: %v", err)
	}
	defer tx.Close()
	rxq := rx.Rx(0)
	r := rx.rings[0].(*ring2)

	// Each frame says which one it is and how long it is, so a frame that
	// arrives can be checked against nothing but itself.
	build := func(seq uint32) []byte {
		n := 100 + int(seq%7)*40
		if seq%3 == 0 {
			n = 3000 + int(seq%11)*500 // larger than a slot
		}
		f := frame(byte(seq), n)
		binary.BigEndian.PutUint32(f[14:], seq)
		binary.BigEndian.PutUint32(f[18:], uint32(n))
		return f
	}
	check := func(f []byte) (seq uint32, ok bool) {
		if len(f) < 22 {
			return 0, false
		}
		seq = binary.BigEndian.Uint32(f[14:])
		return seq, bytes.Equal(f, build(seq))
	}

	var seq uint32
	var delivered, rounds int
	last := int64(-1)
	for rounds = 0; rounds < 6; rounds++ {
		// More than the ring holds, with nobody reading.
		var batch [][]byte
		for i := 0; i < int(r.slots)+700; i++ {
			batch = append(batch, build(seq))
			seq++
		}
		sendFrames(t, tx, batch...)
		// Then read it all back, a few at a time on odd rounds so a queued
		// packet is sometimes the last thing a call can take.
		max := 64
		if rounds%2 == 1 {
			max = 3
		}
		idle := 0
		for idle < 3 {
			descs := rxq.Receive(max)
			if len(descs) == 0 {
				idle++
				rxq.Poll(20 * time.Millisecond)
				continue
			}
			idle = 0
			for _, d := range descs {
				f := rxq.Region().Frame(d)
				if !ours(f) {
					continue
				}
				s, ok := check(f)
				if !ok {
					t.Fatalf("round %d: a %d-byte frame claiming to be number %d is not the frame that was sent",
						rounds, len(f), s)
				}
				if int64(s) <= last {
					t.Fatalf("round %d: frame %d arrived after frame %d", rounds, s, last)
				}
				last = int64(s)
				delivered++
			}
			rxq.Recycle(descs)
		}
	}
	st, _ := rxq.Stats()
	t.Logf("%d sent, %d delivered, %d dropped by the kernel, %d clipped, %d through the socket queue",
		seq, delivered, st.Dropped, st.Backend["oversize"], st.Backend["socket_copies"])
	if c := st.Backend["copy_mismatch"]; c != 0 {
		t.Errorf("copy_mismatch is %d: the socket queue and the ring fell out of step", c)
	}
	if st.Backend["socket_copies"] == 0 {
		t.Error("nothing came through the socket queue, so this run tested nothing")
	}
	if st.Dropped == 0 {
		t.Error("the kernel dropped nothing, so the ring never filled and this run tested nothing")
	}
	if delivered == 0 {
		t.Fatal("nothing was delivered")
	}
	// And the queue is empty once the ring is: nothing left over to be
	// mistaken for the next super-frame.
	var probe [64]byte
	if n, _, err := unix.Recvfrom(rxq.fd, probe[:], unix.MSG_DONTWAIT|unix.MSG_TRUNC); err == nil {
		t.Errorf("a %d-byte packet was left on the socket queue with the ring empty", n)
	}
}

func TestVethLowLatencyMultiQueue(t *testing.T) {
	needRoot(t)
	a, b := vethPair(t)
	rx, err := Open(b, WithTxQueues(0), WithRxQueues(4), WithFrames(1024), WithPromiscuous(), WithLowLatency())
	if err != nil {
		t.Fatalf("open receiver: %v", err)
	}
	defer rx.Close()
	tx, err := Open(a, WithTxQueues(1), WithRxQueues(0))
	if err != nil {
		t.Fatalf("open sender: %v", err)
	}
	defer tx.Close()

	const total = 512
	var frames [][]byte
	for i := 0; i < total; i++ {
		f := frame(byte(i), 100)
		binary.BigEndian.PutUint32(f[len(f)-4:], uint32(i))
		frames = append(frames, f)
	}
	sendFrames(t, tx, frames...)

	perQueue := make([]int, rx.NumRxQueues())
	got := 0
	deadline := time.Now().Add(2 * time.Second)
	for got < total && time.Now().Before(deadline) {
		for i := range perQueue {
			q := rx.RxQueue(i)
			ds := q.Receive(64)
			for _, d := range ds {
				if ours(q.Region().Frame(d)) {
					perQueue[i]++
					got++
				}
			}
			q.Recycle(ds)
		}
	}
	live := 0
	for _, n := range perQueue {
		if n > 0 {
			live++
		}
	}
	t.Logf("received %d of %d, per queue: %v", got, total, perQueue)
	if got != total {
		t.Errorf("received %d of %d across the fanout group", got, total)
	}
	if live < 2 {
		t.Errorf("only %d of %d queues delivered anything", live, len(perQueue))
	}
}

// Waiting is what a caller batches on. It must never claim a batch that is
// not there, and never be true for an empty queue.
func TestVethWaiting(t *testing.T) {
	needRoot(t)
	for _, tc := range []struct {
		name string
		opts []Option
	}{
		{"default ring", nil},
		{"low latency", []Option{WithLowLatency()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := vethPair(t)
			rx, err := Open(b, append([]Option{WithTxQueues(0), WithRxQueues(1), WithPromiscuous()}, tc.opts...)...)
			if err != nil {
				t.Fatalf("open receiver: %v", err)
			}
			tx, err := Open(a, WithTxQueues(1), WithRxQueues(0))
			if err != nil {
				t.Fatalf("open sender: %v", err)
			}
			defer tx.Close()
			rxq := rx.Rx(0)
			collect(t, rxq, 1, 50*time.Millisecond)
			if rxq.Waiting(1) {
				t.Fatal("Waiting(1) on a queue nothing was sent to")
			}

			var frames [][]byte
			for i := 0; i < 20; i++ {
				frames = append(frames, frame(byte(i), 100))
			}
			sendFrames(t, tx, frames...)
			if _, err := rxq.Poll(time.Second); err != nil {
				t.Fatalf("poll: %v", err)
			}
			time.Sleep(20 * time.Millisecond) // all twenty are in the ring by now
			if !rxq.Waiting(1) || !rxq.Waiting(16) {
				t.Errorf("20 packets waiting: Waiting(1)=%v Waiting(16)=%v", rxq.Waiting(1), rxq.Waiting(16))
			}
			if rxq.Waiting(64) {
				t.Error("Waiting(64) with 20 packets waiting")
			}
			if got := collect(t, rxq, 20, time.Second); len(got) != 20 {
				t.Fatalf("received %d of 20", len(got))
			}
			if rxq.Waiting(1) {
				t.Error("Waiting(1) after the queue was drained")
			}
			rx.Close()
			if rxq.Waiting(1) {
				t.Error("Waiting(1) on a closed queue")
			}
		})
	}
}
