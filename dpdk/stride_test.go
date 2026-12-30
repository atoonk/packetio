//go:build linux && cgo && dpdk && (amd64 || arm64)

package dpdk_test

import (
	"errors"
	"fmt"
	"math/rand"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/afpacket"
	"github.com/atoonk/packetio/dpdk"
)

// maySpread reports whether the device the tests run on may have the spread
// layout, and why not.
func maySpread(t *testing.T) (bool, string) {
	t.Helper()
	needRoot(t)
	d, err := open(t)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	reason := dpdk.PlainReason(d)
	return reason == "", reason
}

// spreadsAnyCount skips a test of frame counts with which a driver that registers each
// queue's memory rightly keeps the plain layout.
func spreadsAnyCount(t *testing.T) {
	t.Helper()
	d, err := open(t)
	if err != nil {
		t.Skipf("cannot open a device: %v", err)
	}
	defer d.Close()
	if driver := d.Info().Driver; dpdk.RegistersQueues(driver) {
		t.Skipf("%s does not spread every number of frames", driver)
	}
}

// What a user sees of the stride: the distance between frames, and nothing else.
func TestStrideIsOnlyADistance(t *testing.T) {
	spreadsAnyCount(t)
	spread, reason := maySpread(t)
	gap := 0
	if spread {
		gap = 64
	}
	for _, size := range []int{1024, 2048, 4096, 16384, 65536} {
		mtu := min(size-512, 1500)
		d, err := open(t, dpdk.WithFrameSize(size), dpdk.WithMTU(mtu), dpdk.WithFrames(1027))
		if err != nil {
			t.Fatalf("%d: %v", size, err)
		}
		i, r := d.Info(), d.Region()
		if i.FrameSize != size || i.Stride != size+gap || i.StrideReason != reason {
			t.Errorf("%d: Info has FrameSize %d, Stride %d and StrideReason %q, want a gap of %d and %q",
				size, i.FrameSize, i.Stride, i.StrideReason, gap, reason)
		}
		if c := d.Capabilities(); c.MaxFrameSize != size-dpdk.DataStart {
			t.Errorf("%d: MaxFrameSize is %d, want %d", size, c.MaxFrameSize, size-dpdk.DataStart)
		}
		if r.FrameSize() != size+gap || r.NumFrames() != 1027 || len(r.Bytes()) != 1027*(size+gap) {
			t.Errorf("%d: a region of %d frames, %d apart, %d bytes", size, r.NumFrames(), r.FrameSize(), len(r.Bytes()))
		}
		type at struct{ off, want int }
		places := []at{{dpdk.DataStart, size - dpdk.DataStart}, {dpdk.BufferStart, size - dpdk.BufferStart}, {size - 1, 1}}
		if spread {
			places = append(places, at{size, 0}, at{size + 63, 0})
		}
		for _, f := range []int{0, 1, 63, 64, 1026} {
			start := f * r.FrameSize()
			for _, p := range places {
				if got := len(r.Writable(packetio.Desc{Addr: uint64(start + p.off)})); got != p.want {
					t.Errorf("%d: Writable at %d of frame %d is %d bytes, want %d", size, p.off, f, got, p.want)
				}
			}
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// Where the driver registers each queue's memory, the frames of every queue begin on a page
// or are not spread. Elsewhere they are spread either way.
func TestEveryQueueBeginsOnAPage(t *testing.T) {
	if name, _ := device(); name != "net_null0" {
		t.Skipf("only on net_null, not %s, which may need what this switches off", name)
	}
	if spread, reason := maySpread(t); !spread {
		t.Skipf("this device keeps the plain layout: %s", reason)
	}
	for _, registers := range []bool{false, true} {
		for _, c := range []struct {
			size, frames, depth int
			fits                bool
		}{
			{512, 0, 256, true}, {512, 0, 128, true}, {2048, 0, 256, true}, {4096, 4672, 256, true},
			{4096, 4099, 256, false}, {2048, 1027, 32, false}, {2048, 300, 16, false},
		} {
			t.Run(fmt.Sprintf("%v/%+v", registers, c), func(t *testing.T) {
				dpdk.SetRegistersQueues(t, registers)
				name, opts := device()
				opts = append(opts, dpdk.WithFrameSize(c.size), dpdk.WithTxQueues(2), dpdk.WithRxQueues(3),
					dpdk.WithTxDepth(c.depth), dpdk.WithRxDepth(c.depth), dpdk.WithMTU(128))
				if c.frames != 0 {
					opts = append(opts, dpdk.WithFrames(c.frames))
				}
				d, err := dpdk.Open(name, opts...)
				if err != nil {
					t.Fatal(err)
				}
				defer d.Close()
				i, starts := d.Info(), dpdk.ShareStarts(d)
				if len(starts) != 5 || i.Frames != d.Region().NumFrames() || c.frames != 0 && i.Frames != c.frames {
					t.Errorf("%d frames, the region has %d, for %d queues", i.Frames, d.Region().NumFrames(), len(starts))
				}
				if want := c.fits || !registers; (i.Stride == c.size+64) != want || !want && !strings.Contains(i.StrideReason, "registers for both") {
					t.Errorf("stride %d, %q", i.Stride, i.StrideReason)
				}
				for q, at := range starts {
					if c.fits && at%4096 != 0 {
						t.Errorf("queue %d begins %d into a page", q, at%4096)
					}
				}
				exercise(t, d)
			})
		}
	}
}

// A card may be told of each queue's memory by itself: in whole pages, or as the hugepage
// that all of it is in. No frame that begins in such a piece may end behind it.
func TestFramesOfTwoQueuesAreApart(t *testing.T) {
	const page, huge = 4096, 2 << 20
	rnd := rand.New(rand.NewSource(1))
	good, bad := 0, 0
	for range 30000 {
		stride := uint64(512)<<rnd.Intn(5) + 64
		hugepage := []uint64{page, huge, huge, 1 << 30}[rnd.Intn(4)]
		base := uint64(1<<31) - uint64(rnd.Intn(3*huge/page))*page
		var counts []int
		for range 1 + rnd.Intn(4) {
			n := 1 + rnd.Intn(3000)
			if rnd.Intn(4) > 0 {
				n = (n + 63) / 64 * 64
			}
			counts = append(counts, n)
		}
		want, at := true, base // by going over all the frames
		for _, n := range counts {
			from, to := at, at+uint64(n)*stride
			at = to
			lo, hi := from/page*page, (to+page-1)/page*page
			if hi < from/hugepage*hugepage+hugepage {
				lo = from / hugepage * hugepage
				hi = lo + hugepage
			}
			frame := base
			for _, m := range counts {
				for range m {
					if b := frame + uint64(dpdk.BufferStart); lo <= b && b < hi && frame+stride > hi {
						want = false
					}
					frame += stride
				}
			}
		}
		if err := dpdk.Apart(counts, base, stride, hugepage); (err == nil) != want {
			t.Fatalf("%v frames %d apart from %#x in pages of %#x: %v, want %v", counts, stride, base, hugepage, err, want)
		}
		if want {
			good++
		} else {
			bad++
		}
	}
	if good < 1000 || bad < 1000 {
		t.Errorf("%d were apart and %d were not: both have to be tried", good, bad)
	}
}

func TestSinglePagesKeepThePlainLayout(t *testing.T) {
	const card = "0000:01:00.0,"
	for args, plain := range map[string]bool{
		card: false, card + "mr_mempool_reg_en=1": false, card + "rx_vec_en=0": false, card + "mr_mempool_reg_en=0x1": false,
		card + "mr_ext_memseg_en=1": false, card + "mr_ext_memseg_en=0": true, card + "mr_mempool_reg_en=0": true,
		card + "rx_vec_en=1,mr_mempool_reg_en=0x0": true,
	} {
		if r := dpdk.SinglePages(args); (r != "") != plain {
			t.Errorf("%s: %q", args, r)
		}
	}
}

// What counts is what the port was probed with, whoever asked for that, and only where the
// driver registers each queue's memory.
func TestThePortsOwnArgumentsCount(t *testing.T) {
	if name, _ := device(); name != "net_null0" {
		t.Skipf("only on net_null, not %s", name)
	}
	if spread, reason := maySpread(t); !spread {
		t.Skipf("this device keeps the plain layout: %s", reason)
	}
	dpdk.WholeMemory(t, "copy") // an argument that net_null has
	for _, c := range []struct {
		name, args       string
		registers, plain bool
	}{
		{"net_null70", "copy=0", true, true}, {"net_null71", "copy=1", true, false},
		{"net_null72", "size=128", true, false}, {"net_null73", "copy=0", false, false},
		{"net_null74", "", true, true}, // probed below
	} {
		if c.args == "" {
			if err := dpdk.Probe(c.name + ",copy=0"); err != nil {
				t.Fatal(err)
			}
		}
		dpdk.SetRegistersQueues(t, c.registers)
		d, err := dpdk.Open(c.name, dpdk.WithDevArgs(c.args), dpdk.WithoutHugePages(256),
			dpdk.WithEALArgs("-a", "0000:01:00.0,copy=0")) // of another device
		if err != nil {
			t.Fatal(err)
		}
		if i := d.Info(); (i.Stride == i.FrameSize) != c.plain || c.plain && !strings.Contains(i.StrideReason, "copy=0") {
			t.Errorf("%+v: Stride %d, StrideReason %q", c, i.Stride, i.StrideReason)
		}
		d.Close()
	}
}

func TestWhichDriversRegisterQueues(t *testing.T) {
	for driver, does := range map[string]bool{
		"mlx5_pci": true, "mlx5_auxiliary": true, "net_bonding": true, "net_failsafe": true, "net_netvsc": true,
		"net_ixgbe": false, "net_i40e": false, "net_ice": false, "net_ena": false, "net_null": false, "net_mlx4": false,
	} {
		if dpdk.RegistersQueues(driver) != does {
			t.Errorf("%s: %v", driver, !does)
		}
	}
}

// The way back for a program that needs the old distance: every device takes it,
// and says that it was asked to.
func TestPowerOfTwoFrames(t *testing.T) {
	needRoot(t)
	for _, size := range []int{2048, 4096} {
		d, err := open(t, dpdk.WithFrameSize(size), dpdk.WithPowerOfTwoFrames())
		if err != nil {
			t.Fatal(err)
		}
		if i := d.Info(); i.Stride != size || d.Region().FrameSize() != size || i.StrideReason != "WithPowerOfTwoFrames was given" {
			t.Errorf("%d: Stride %d, FrameSize %d, StrideReason %q", size, i.Stride, d.Region().FrameSize(), i.StrideReason)
		}
		exercise(t, d)
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	}
}

// StrideReason is what failed, without whatever DPDK happened to log last.
func TestStrideReasonHasNoLogLine(t *testing.T) {
	if spread, reason := maySpread(t); !spread {
		t.Skipf("this device keeps the plain layout: %s", reason)
	}
	d, err := open(t)
	if err != nil {
		t.Fatal(err)
	}
	port := d.Info().Port
	d.Close()
	free, err := dpdk.OccupyRegion(port)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = dpdk.OccupyRegion(port); err == nil || !strings.Contains(err.Error(), "the environment said") {
		t.Fatalf("an error of DPDK's has no log line, so this shows nothing: %v", err)
	}
	dpdk.FailAt(t, func(step string, stride int) error {
		if step == "reserve" && stride%128 == 0 {
			return free() // the second try can have it
		}
		return nil
	})
	if d, err = open(t); err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if r := d.Info().StrideReason; !strings.Contains(r, "already exists") || strings.Contains(r, "the environment said") {
		t.Errorf("StrideReason is %q", r)
	}
}

// Whatever goes wrong with the spread layout, wherever, the device opens with
// the plain one, says why, carries packets, and has left nothing behind that
// stops the next Open from having the spread one.
func TestOpenFallsBackToThePlainLayout(t *testing.T) {
	spreadsAnyCount(t)
	if spread, reason := maySpread(t); !spread {
		t.Skipf("this device keeps the plain layout: %s", reason)
	}
	name, opts := device()
	opts = append(opts, dpdk.WithTxQueues(2), dpdk.WithRingsPerQueue(2), dpdk.WithRxQueues(3),
		dpdk.WithFrames(4099), dpdk.WithTxDepth(256), dpdk.WithRxDepth(256))
	steps := map[string]int{}
	dpdk.FailAt(t, func(step string, _ int) error { steps[step]++; return nil })
	d, err := dpdk.Open(name, opts...)
	if err != nil {
		t.Skipf("this device does not open with several queues: %v", err)
	}
	d.Close()
	if len(steps) != 1+7+7 {
		t.Fatalf("Open went through %v, want a reservation, 7 pools and 7 queues", steps)
	}
	boom := errors.New("made to fail")
	for step := range steps {
		t.Run(step, func(t *testing.T) {
			dpdk.FailAt(t, func(s string, stride int) error {
				if s == step && stride%128 == 64 {
					return boom
				}
				return nil
			})
			for round := 0; round < 2; round++ {
				d, err := dpdk.Open(name, opts...)
				if err != nil {
					t.Fatalf("round %d: did not open at all: %v", round, err)
				}
				i := d.Info()
				if i.Stride != i.FrameSize || !strings.Contains(i.StrideReason, boom.Error()) {
					t.Errorf("round %d: Stride %d, StrideReason %q", round, i.Stride, i.StrideReason)
				}
				exercise(t, d)
				if err := d.Close(); err != nil {
					t.Errorf("round %d: close: %v", round, err)
				}
			}
			// Refused both ways, the error is the second one, and still
			// nothing is left behind.
			dpdk.FailAt(t, func(s string, stride int) error {
				if s == step {
					return fmt.Errorf("refused %d", stride)
				}
				return nil
			})
			d, err := dpdk.Open(name, opts...)
			if err == nil {
				d.Close()
				t.Fatal("opened, with every layout refused")
			}
			if strings.Contains(err.Error(), fmt.Sprint(2048+64)) {
				t.Errorf("reports the first try and not the second: %v", err)
			}
			dpdk.FailAt(t, nil)
			if d, err = dpdk.Open(name, opts...); err != nil {
				t.Fatalf("after a failed Open: %v", err)
			}
			if i := d.Info(); i.Stride != i.FrameSize+64 || i.StrideReason != "" {
				t.Errorf("after a failed Open: Stride %d, StrideReason %q", i.Stride, i.StrideReason)
			}
			exercise(t, d)
			d.Close()
		})
	}
}

// exercise sends on every queue and receives on every queue, each frame several
// times over, forwards between them, and checks that none was lost.
func exercise(t *testing.T, d *dpdk.Device) {
	t.Helper()
	if err := busy(d); err != nil {
		t.Fatal(err)
	}
}

// busy is exercise for a goroutine of its own.
func busy(d *dpdk.Device) error {
	pkt := frame(64)
	for i := 0; i < d.NumTxQueues(); i++ {
		q := d.TxQueue(i)
		for n := 0; n < 4*d.Info().Frames; {
			k, err := q.SendFunc(32, func(_ int, b []byte) int { return copy(b, pkt) })
			if err != nil || k == 0 {
				return fmt.Errorf("transmit queue %d: sent %d after %d: %v", i, k, n, err)
			}
			n += k
		}
		// What is still in flight is this queue's own, and must not reach a
		// receive queue below.
		for q.NumInFlight() > 0 && q.Complete(1024) > 0 {
		}
	}
	for i := 0; i < d.NumRxQueues(); i++ {
		rx, tx := d.RxQueue(i), d.TxQueue(i%d.NumTxQueues())
		var back []packetio.Desc
		for n, idle := 0, 0; n < 4*d.Info().Frames && idle < 100; {
			rx.Fill(rx.NumFreeFillSlots())
			descs := rx.Receive(32)
			if len(descs) == 0 {
				idle++
				continue
			}
			idle = 0
			n += len(descs)
			for k := range descs {
				descs[k].Len = 64 // net_null delivers whatever is there
			}
			sent := tx.Transmit(descs)
			rx.Recycle(descs[sent:])
			back = tx.Reclaim(1024, back[:0])
			rx.Recycle(back)
		}
		st, _ := rx.Stats()
		ts, _ := tx.Stats()
		for _, k := range []string{"pool_rejected", "mempool_drops", "foreign"} {
			if st.Backend[k] != 0 || ts.Backend[k] != 0 {
				return fmt.Errorf("receive queue %d: %s is %d and %d", i, k, st.Backend[k], ts.Backend[k])
			}
		}
		if err := rx.Err(); err != nil {
			return fmt.Errorf("receive queue %d: %w", i, err)
		}
	}
	return nil
}

func TestWhichDevicesKeepThePlainLayout(t *testing.T) {
	const pa, va = 1, 2
	for _, c := range []struct {
		arch, driver string
		iova         int
		spread       bool
	}{
		{"amd64", "net_ixgbe", va, true}, {"amd64", "net_ixgbe_vf", va, true}, {"amd64", "net_i40e", va, true},
		{"amd64", "net_ice", va, true}, {"amd64", "net_iavf", va, true}, {"amd64", "net_ena", va, true},
		{"amd64", "net_af_packet", va, true}, {"amd64", "net_null", va, true}, {"amd64", "net_never_heard_of", va, true},
		{"amd64", "net_ixgbe", pa, false}, {"amd64", "net_ena", pa, false}, {"amd64", "net_ixgbe", 0, false},
		{"amd64", "net_af_xdp", va, false},
		{"amd64", "mlx5_pci", va, false}, {"amd64", "mlx5_auxiliary", va, false}, {"amd64", "mlx5_pci", pa, false},
		{"amd64", "net_mlx4", va, false}, {"arm64", "mlx5_pci", va, false},
		{"arm64", "net_ena", va, false}, {"arm64", "net_null", va, false},
	} {
		if r := dpdk.LayoutReason(c.arch, c.driver, c.iova); (r == "") != c.spread {
			t.Errorf("%s on %s, IOVA mode %d: %q", c.driver, c.arch, c.iova, r)
		} else if c.iova == pa && !strings.Contains(r, "IOVA PA") {
			t.Errorf("%s with physical addresses: the reason does not mention physical ones: %q", c.driver, r)
		} else if c.iova == 0 && !strings.Contains(r, "does not say") {
			t.Errorf("%s with unknown addresses: %q", c.driver, r)
		}
	}
}

// Every frame has one owner, however the division comes out.
func TestDivideLeavesNoFrameOut(t *testing.T) {
	for _, c := range [][4]int{{1024, 1, 1, 1}, {1027, 2, 4, 3}, {4099, 0, 1, 3}, {512, 3, 1, 0}, {131, 8, 4, 32}} {
		names, runs := dpdk.Divide(c[0], c[1], c[2], c[3])
		if len(runs) != c[1]*c[2]+c[3] {
			t.Fatalf("%v: %d shares", c, len(runs))
		}
		next, seen := 0, map[string]bool{}
		for i, r := range runs {
			if r[0] != next || r[1] <= 0 || seen[names[i]] {
				t.Errorf("%v: share %d, %s, is %v", c, i, names[i], r)
			}
			next, seen[names[i]] = r[0]+r[1], true
		}
		if next != c[0] {
			t.Errorf("%v: %d frames given out", c, next)
		}
	}
}

// Packets of every length cross a real driver whole, in both directions and in
// both layouts, up to MaxFrameSize, and neither side ever writes to the line
// between two frames.
func TestEveryLengthOverVeth(t *testing.T) {
	name, peer := vethPair(t)
	const size = 4096
	most := size - dpdk.DataStart
	for _, n := range []string{name, peer} {
		if out, err := exec.Command("ip", "link", "set", n, "mtu", fmt.Sprint(most-14)).CombinedOutput(); err != nil {
			t.Fatalf("mtu: %v: %s", err, out)
		}
		exec.Command("ethtool", "-K", n, "gso", "off", "gro", "off", "tso", "off", "tx", "off").Run()
	}
	// The driver's ring frame is the packet and 32 bytes. That is the largest it
	// takes for this much room. A block holds a whole number of them, and must be
	// whole pages.
	ringFrame := most + 32
	for i, spread := range []bool{true, false} {
		t.Run(fmt.Sprintf("spread=%v", spread), func(t *testing.T) {
			dpdk.FailAt(t, func(step string, stride int) error {
				if !spread && stride != size {
					return errors.New("not wanted")
				}
				return nil
			})
			// The driver's MTU is 1500 at most, which stops neither direction.
			d, err := dpdk.Open(fmt.Sprintf("net_af_packet%d,iface=%s,blocksz=%d,framesz=%d", 5+i, name, 128*ringFrame, ringFrame),
				dpdk.WithoutHugePages(256), dpdk.WithTxQueues(1), dpdk.WithRxQueues(1),
				dpdk.WithFrameSize(size), dpdk.WithFrames(1027),
				dpdk.WithTxDepth(256), dpdk.WithRxDepth(256), dpdk.WithPromiscuous())
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close()
			if reason := dpdk.PlainReason(d); spread && reason != "" {
				t.Skipf("this driver keeps the plain layout: %s", reason)
			}
			if got := d.Info().Stride != size; got != spread {
				t.Fatalf("Stride %d: %s", d.Info().Stride, d.Info().StrideReason)
			}
			k, err := afpacket.Open(peer, afpacket.WithFrameSize(8192), afpacket.WithTxQueues(1), afpacket.WithRxQueues(1))
			if err != nil {
				t.Fatal(err)
			}
			defer k.Close()

			r := d.Region()
			gaps := func(visit func(b []byte)) {
				for f := 0; f < r.NumFrames(); f++ {
					visit(r.Bytes()[f*r.FrameSize()+size : (f+1)*r.FrameSize()])
				}
			}
			gaps(func(b []byte) {
				for i := range b {
					b[i] = 0xa5
				}
			})
			crossAll(t, "out", d.TxQueue(0), k.RxQueue(0), most, d.Info().Frames)
			crossAll(t, "from", d.TxQueue(0), k.RxQueue(0), most, d.Info().Frames)
			// The kernel puts its own header in the ring frame, so what comes
			// in through this driver stops a little short.
			crossAll(t, "in", k.TxQueue(0), d.RxQueue(0), most-176, d.Info().Frames)
			crossAll(t, "into", k.TxQueue(0), d.RxQueue(0), most-176, d.Info().Frames)
			gaps(func(b []byte) {
				if n := strings.Count(string(b), "\xa5"); n != len(b) {
					t.Fatalf("%d bytes between two frames were written", len(b)-n)
				}
			})
			if n, err := d.TxQueue(0).SendFunc(1, func(_ int, b []byte) int {
				if len(b) != most {
					t.Errorf("SendFunc offers %d bytes, want %d", len(b), most)
				}
				return len(b) + 1
			}); n != 0 || !errors.Is(err, packetio.ErrBadLength) {
				t.Errorf("a packet one byte too long: sent %d, %v", n, err)
			}
			descs := d.TxQueue(0).Alloc(1)
			descs[0].Len = uint32(most) + 1
			if n := d.TxQueue(0).Transmit(descs); n != 0 {
				t.Error("Transmit took a packet that ends between two frames")
			}
			d.TxQueue(0).Free(descs)
		})
	}
}

// crossAll sends packets of every length from 60 to most, at least twice as
// many as there are frames, and compares each at the other side.
func crossAll(t *testing.T, way string, tx packetio.TxQueue, rx packetio.RxQueue, most, frames int) {
	t.Helper()
	fill := func(b []byte, n int) int {
		b = b[:n]
		copy(b, []byte{2, 0, 0, 0, 0, 1, 2, 0, 0, 0, 0, 2, 0x88, 0xb5, byte(n >> 8), byte(n)})
		for i := 16; i < n; i++ {
			b[i] = byte(i*7 + n)
		}
		return n
	}
	want := make([]byte, most)
	got := map[int]bool{}
	var mem []byte
	if way == "into" {
		mem = make([]byte, 32*most)
	}
	packets := func(visit func(b []byte)) {
		if mem != nil {
			into := make([]packetio.Desc, 32)
			for i := range into {
				into[i] = packetio.Desc{Addr: uint64(i * most), Len: uint32(most)}
			}
			n, _, err := rx.(packetio.BatchReceiver).ReceiveInto(mem, into)
			if err != nil {
				t.Fatal(err)
			}
			for _, d := range into[:n] {
				visit(mem[d.Addr:][:d.Len])
			}
			return
		}
		rx.Fill(rx.NumFreeFillSlots())
		descs := rx.Receive(32)
		for _, d := range descs {
			visit(rx.Region().Frame(d))
		}
		rx.Recycle(descs)
	}
	take := func() {
		packets(func(b []byte) {
			if len(b) < 16 || b[12] != 0x88 || b[13] != 0xb5 {
				return
			}
			n := int(b[14])<<8 | int(b[15])
			if n < 60 || n > most || len(b) != n || string(b) != string(want[:fill(want, n)]) {
				t.Fatalf("%s: a packet of %d bytes arrived as %d, or changed", way, n, len(b))
			}
			got[n] = true
		})
	}
	send := func(n, count int) (int, error) {
		return tx.SendFunc(count, func(i int, b []byte) int { return fill(b, n+i) })
	}
	if way == "from" {
		out := make([]byte, 8*(most+1))
		send = func(n, count int) (int, error) {
			from := make([]packetio.Desc, count)
			for i := range from {
				from[i] = packetio.Desc{Addr: uint64(i*(most+1) + i%2), Len: uint32(n + i)}
				fill(out[from[i].Addr:], n+i)
			}
			return tx.(packetio.BatchTransmitter).TransmitFrom(out, from)
		}
	}
	deadline := time.Now().Add(20 * time.Second)
	for round := 0; round < 4 || len(got) < most-59; round++ {
		for n := 60; n <= most; {
			if time.Now().After(deadline) {
				t.Fatalf("%s: %d of %d lengths arrived", way, len(got), most-59)
			}
			k, err := send(n, min(8, most+1-n))
			if err != nil {
				t.Fatal(err)
			}
			n += k
			take()
		}
	}
}
