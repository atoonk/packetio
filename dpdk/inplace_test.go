//go:build linux && cgo && dpdk && (amd64 || arm64)

package dpdk_test

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"unsafe"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk"
)

// shared opens an arena and two devices that use it, with what a program has: the names in inplace.go.
func shared(t *testing.T) (*dpdk.Arena, [2]*dpdk.Device) {
	t.Helper()
	if os.Geteuid() != 0 {
		t.Skip("needs root")
	}
	a, err := dpdk.NewArena(1024, -1, dpdk.WithoutHugePages(256))
	if errors.Is(err, packetio.ErrUnsupported) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	var ds [2]*dpdk.Device
	for i, name := range []string{"net_null130", "net_null131"} {
		ds[i], err = dpdk.Open(name, dpdk.WithArenas(dpdk.ArenaQueues{Arena: a, Rx: 1, Tx: 1}), dpdk.WithRxDepth(128), dpdk.WithTxDepth(128))
		if err != nil {
			t.Fatal(err)
		}
	}
	return a, ds
}

// Packets go from one device to the other, and back into the arena.
func TestForwardInPlace(t *testing.T) {
	a, ds := shared(t)
	in, out := ds[0].ArenaRx(0), ds[1].ArenaTx(0)
	in.SetTag(7)
	packets, frames := a.Packets(), make([]uint32, 64)
	memory, first, stride := a.Memory()
	for range 100 {
		n, size, err := in.Receive(frames)
		if err != nil || n != len(frames) {
			t.Fatal(n, err)
		}
		var sum uint64
		for _, f := range frames[:n] {
			p, room := &packets[f], a.Frame(f)
			if p.Tag != 7 || int(p.Offset)+int(p.Length) > len(room) || cap(room) != len(room) {
				t.Fatalf("frame %d: %+v in %d bytes", f, *p, len(room))
			}
			if &room[0] != &memory[first+int(f)*stride] {
				t.Fatalf("frame %d is not where Memory has it", f)
			}
			for i := range room {
				room[i] = byte(f) // all of it is the program's
			}
			sum += uint64(p.Length)
		}
		if sum != size {
			t.Errorf("%d bytes, and the packets have %d", size, sum)
		}
		sent, _, err := out.Send(frames[:n])
		if err != nil {
			t.Fatal(err)
		}
		if err := a.Release(frames[sent:n]); err != nil {
			t.Fatal(err)
		}
	}
	for _, d := range ds {
		if d.TxQueue(0) != nil || d.RxQueue(0) != nil || d.ArenaRx(1) != nil || d.ArenaTx(1) != nil || len(d.Region().Bytes()) != 0 {
			t.Error("it has queues that it should not have")
		}
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	}
	if n, _, err := in.Receive(frames); n != 0 || !errors.Is(err, packetio.ErrClosed) {
		t.Errorf("receiving from a closed device: %d, %v", n, err)
	}
	if n, _, err := out.Send(frames[:1]); n != 0 || !errors.Is(err, packetio.ErrClosed) {
		t.Errorf("sending to a closed device: %d, %v", n, err)
	}
	if a.NumFree() != 1024 || a.Err() != nil {
		t.Errorf("%d frames are free, %v", a.NumFree(), a.Err())
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Errorf("closing it again: %v", err)
	}
	if _, err := a.Alloc(frames); !errors.Is(err, packetio.ErrClosed) {
		t.Errorf("a frame of a closed arena: %v", err)
	}
	if err := a.Err(); !errors.Is(err, packetio.ErrClosed) {
		t.Errorf("a closed arena: %v", err)
	}
}

// An arena that the program still has frames of does not close, and does when they are released.
func TestArenaClosesLater(t *testing.T) {
	for name, release := range map[string]func(*dpdk.Arena, []uint32) error{
		"Release": func(a *dpdk.Arena, frames []uint32) error { return a.Release(frames) },
		"Recover": func(a *dpdk.Arena, _ []uint32) error { _, err := a.Recover(nil); return err },
	} {
		t.Run(name, func(t *testing.T) {
			a, ds := shared(t)
			frames := make([]uint32, 64)
			if n, _, err := ds[0].ArenaRx(0).Receive(frames); n != 64 || err != nil {
				t.Fatal(n, err)
			}
			for _, d := range ds {
				if err := d.Close(); err != nil {
					t.Fatal(err)
				}
			}
			for range 2 {
				if err := a.Close(); err == nil || !strings.Contains(err.Error(), "64 frames") || a.Err() != nil {
					t.Fatalf("with frames of the program's: %v, %v", err, a.Err())
				}
			}
			if err := release(a, frames); err != nil {
				t.Fatal(err)
			}
			if err := a.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// A frame has room for a packet of a 1500-byte network also in steps of 1024 bytes, unless it was made smaller.
func TestArenaFrameSize(t *testing.T) {
	for _, c := range []struct {
		opts  []dpdk.Option
		least int
		most  int
	}{{nil, 2 * 1024, 4096}, {[]dpdk.Option{dpdk.WithFrameSize(2048)}, 1024, 2047}} {
		a, err := dpdk.NewArena(8, -1, append(c.opts, dpdk.WithoutHugePages(256))...)
		if os.Geteuid() != 0 || errors.Is(err, packetio.ErrUnsupported) {
			t.Skip("no arenas here: ", err)
		}
		if err != nil {
			t.Fatal(err)
		}
		if room := len(a.Frame(0)) - 128; room < c.least || room > c.most {
			t.Errorf("a frame has room for %d bytes, want %d to %d", room, c.least, c.most)
		}
		if err := a.Close(); err != nil {
			t.Error(err)
		}
	}
}

// Too little room is an error, and not a queue without packets.
func TestArenaReceiveNeedsRoom(t *testing.T) {
	a, ds := shared(t)
	if n, _, err := ds[0].ArenaRx(0).Receive(make([]uint32, dpdk.ReceiveBurst-1)); n != 0 || err == nil {
		t.Errorf("received %d, %v", n, err)
	}
	if n, _, err := ds[0].ArenaRx(0).Receive(make([]uint32, dpdk.ReceiveBurst)); n != dpdk.ReceiveBurst || err != nil {
		t.Errorf("received %d, %v", n, err)
	}
	if _, err := a.Recover(nil); err != nil {
		t.Fatal(err)
	}
	for _, d := range ds {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	}
	if err := a.Close(); err != nil {
		t.Error(err)
	}
}

// Workers with an arena each may have several send queues, and each queue says whose it is.
func TestArenaOfAQueue(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("needs root")
	}
	b, err := dpdk.NewArena(4096, -1, dpdk.WithoutHugePages(256))
	if errors.Is(err, packetio.ErrUnsupported) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	c, err := dpdk.NewArena(4096, -1)
	if err != nil {
		t.Fatal(err)
	}
	d, err := dpdk.Open("net_null77", dpdk.WithRxDepth(64), dpdk.WithTxDepth(64),
		dpdk.WithArenas(dpdk.ArenaQueues{Arena: b, Rx: 1, Tx: 1}), dpdk.WithArenas(dpdk.ArenaQueues{Arena: c, Rx: 1, Tx: 2}))
	if err != nil {
		t.Fatal(err)
	}
	if d.ArenaRx(0).Arena() != b || d.ArenaTx(0).Arena() != b {
		t.Error("the queues are not of its arena")
	}
	if d.ArenaRx(1).Arena() != c || d.ArenaTx(1).Arena() != c || d.ArenaTx(2).Arena() != c || d.ArenaTx(3) != nil {
		t.Error("WithArenas a second time did not add its queues")
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	var all sync.WaitGroup
	for range 8 {
		all.Add(1)
		go func() {
			defer all.Done()
			if err := b.Close(); err != nil {
				t.Error(err)
			}
		}()
	}
	all.Wait()
	if b.Packets() != nil {
		t.Error("it still has its packets")
	}
	if err := c.Close(); err != nil {
		t.Error(err)
	}
}

// Packets of the program's own, one that cannot be sent, and what is left after a panic.
func TestArenaOwnPackets(t *testing.T) {
	a, ds := shared(t)
	frames, tx := make([]uint32, 4), ds[0].ArenaTx(0)
	if n, err := a.Alloc(frames); n != 4 || err != nil {
		t.Fatal(n, err)
	}
	for _, f := range frames {
		p := &a.Packets()[f]
		p.Length = uint16(copy(a.Frame(f)[p.Offset:], bytes.Repeat([]byte{1}, 60)))
	}
	a.Packets()[frames[2]].Length = 0
	n, _, err := tx.Send(frames)
	var bad *dpdk.BadPacket
	if n != 0 || !errors.As(err, &bad) || bad.Index() != 2 || !errors.Is(err, packetio.ErrBadLength) {
		t.Fatalf("a packet without a length: %d, %v", n, err)
	}
	if err := a.Close(); err == nil {
		t.Fatal("it closed under two devices")
	}
	a.Packets()[frames[2]].Length = 60
	if n, size, err := tx.Send(frames[:3]); n != 3 || size != 180 || err != nil {
		t.Errorf("sent %d of 3, %d bytes, %v", n, size, err)
	}
	if n, err := a.Recover(nil); n != 1 || err != nil {
		t.Errorf("recovered %d, %v", n, err)
	}
	for _, d := range ds {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	}
	if err := a.Close(); err != nil {
		t.Error(err)
	}
}

// A frame that is freed twice ends the arena, and everything that a program looks at says so.
func TestArenaEnds(t *testing.T) {
	a, ds := shared(t)
	frames := make([]uint32, 64)
	if n, _, err := ds[0].ArenaRx(0).Receive(frames); n == 0 || err != nil {
		t.Fatal(n, err)
	}
	if err := a.Release(frames[:1]); err != nil {
		t.Fatal(err)
	}
	again := a.Release(frames[:1])
	_, _, receive := ds[0].ArenaRx(0).Receive(frames)
	_, _, send := ds[1].ArenaTx(0).Send(frames[1:2])
	for what, err := range map[string]error{"freeing": again, "receiving": receive, "sending": send, "Err": a.Err(), "closing": errors.Join(ds[0].Close(), ds[1].Close()), "Close": a.Close()} {
		if !errors.Is(err, packetio.ErrQueueFailed) || !strings.Contains(err.Error(), "not the caller's") {
			t.Errorf("%s: %v", what, err)
		}
	}
	if len(a.Packets()) != 1024 || len(a.Frame(0)) == 0 {
		t.Error("the memory is gone")
	}
}

// WithArenas says how many queues a device has, and refuses what makes no sense before DPDK sees it.
func TestWithArenas(t *testing.T) {
	a := &dpdk.Arena{}
	if _, err := dpdk.Open("net_null132", dpdk.WithArenas(), dpdk.WithQueues(1)); err == nil || !strings.Contains(err.Error(), "without an arena") {
		t.Errorf("no arena: %v", err)
	}
	for _, o := range []dpdk.Option{dpdk.WithRxDepth(64), dpdk.WithFrames(64), dpdk.WithPowerOfTwoFrames(), dpdk.WithArenas()} {
		if _, err := dpdk.NewArena(64, -1, o); err == nil || !strings.Contains(err.Error(), "no other option") {
			t.Errorf("NewArena took an option that it does not use: %v", err)
		}
	}
	for _, q := range [][]dpdk.ArenaQueues{{{Rx: 1}}, {{Arena: a}}, {{Arena: a, Rx: 2}}, {{Arena: a, Rx: -1, Tx: 2}}} {
		if _, err := dpdk.Open("net_null132", dpdk.WithArenas(q...)); err == nil || !strings.Contains(err.Error(), "WithArenas") {
			t.Errorf("%+v: %v", q, err)
		}
	}
	if s := unsafe.Sizeof(dpdk.Packet{}); s != 16 {
		t.Errorf("a packet's entry has %d bytes, and four of them share a cache line", s)
	}
}

// A program makes its arenas before it opens the first card. DPDK then has to look for cards later on.
func TestCardAfterArena(t *testing.T) {
	if os.Getenv("PACKETIO_ARENA_FIRST") == "" {
		if os.Geteuid() != 0 {
			t.Skip("needs root")
		}
		cmd := exec.Command(os.Args[0], "-test.run=^TestCardAfterArena$", "-test.v")
		cmd.Env = append(os.Environ(), "PACKETIO_ARENA_FIRST=1")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		if strings.Contains(string(out), "--- SKIP") {
			t.Skipf("%s", out)
		}
		return
	}
	// A bridge is a PCI device that no driver of DPDK takes. What matters is that it was found.
	bridges, _ := os.ReadDir("/sys/bus/pci/drivers/pcieport")
	name := ""
	for _, b := range bridges {
		if strings.Count(b.Name(), ":") == 2 {
			name = b.Name()
		}
	}
	if name == "" {
		t.Skip("there is no PCI bridge")
	}
	a, err := dpdk.NewArena(256, -1, dpdk.WithoutHugePages(64))
	if errors.Is(err, packetio.ErrUnsupported) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	if err := dpdk.Probe(name); err == nil || !strings.Contains(err.Error(), "not supported") {
		t.Errorf("%s: %v", name, err)
	}
	if err := a.Close(); err != nil {
		t.Error(err)
	}
}
