//go:build linux && cgo && dpdk && (amd64 || arm64)

package dpdk

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk/internal/burst/fakeport"
	"github.com/atoonk/packetio/dpdk/internal/eal"
)

const arenaDepth = 64

// onArenas opens a device with its frames in these arenas.
func onArenas(name string, uses []arenaUse, opts ...Option) (*Device, error) {
	rx, tx := 0, 0
	for _, u := range uses {
		rx, tx = rx+u.rx, tx+u.tx
	}
	all := []Option{WithoutHugePages(256), WithRxQueues(rx), WithTxQueues(tx), WithRxDepth(arenaDepth), WithTxDepth(arenaDepth),
		func(c *config) { c.arenas = uses }}
	return Open(name, append(all, opts...)...)
}

var used = map[string]int{}

// once is a name for a device that will not close, and another one if the test runs again.
func once(name string) string {
	used[name]++
	return fmt.Sprintf("%s_%d", name, used[name])
}

// copying opens the same device as everybody does, and closes it again.
func copying(t *testing.T, name string) {
	t.Helper()
	d, err := Open(name, WithoutHugePages(256), WithRxQueues(1), WithTxQueues(1), WithRxDepth(arenaDepth), WithTxDepth(arenaDepth), WithFrames(512))
	if err != nil {
		t.Fatalf("%s does not open to copy: %v", name, err)
	}
	if got, _, err := d.Rx(0).ReceiveInto(make([]byte, 2048), []packetio.Desc{{Len: 2048}}); err != nil || got == 0 && strings.HasPrefix(name, "net_null") {
		t.Errorf("%s received %d packets: %v", name, got, err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
}

// leavesDevices is for a test after which devices count as abandoned. Those that come later do without that.
func leavesDevices(t *testing.T) {
	notClosed.Lock()
	defer notClosed.Unlock()
	was := maps.Clone(notClosed.why)
	t.Cleanup(func() {
		notClosed.Lock()
		defer notClosed.Unlock()
		notClosed.why = was
	})
}

func anArena(t *testing.T, frames int) *arena {
	t.Helper()
	leavesDevices(t)
	if os.Geteuid() != 0 {
		t.Skip("needs root")
	}
	if err := eal.Init(eal.Args{NoHuge: true, Memory: 256}); err != nil {
		t.Skip(err)
	}
	a, err := newArena(frames, 2048, -1)
	if why := layoutReason(runtime.GOARCH, "", eal.IOVAMode()); why != "" {
		if !errors.Is(err, packetio.ErrUnsupported) || !strings.Contains(err.Error(), why) {
			t.Fatalf("an arena where frames cannot be spread: %v, want %q", err, why)
		}
		t.Skip(why)
	}
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// whole checks that nobody uses an arena and nothing is missing.
func whole(t *testing.T, a *arena) {
	t.Helper()
	if a.free != a.frames || a.users != 0 || a.mem.Level() != a.frames {
		t.Errorf("%d frames, and %d are free, %d on the stack; %d devices are left", a.frames, a.free, a.mem.Level(), a.users)
	}
	if err := a.close(); err != nil {
		t.Errorf("the arena does not close: %v", err)
	}
	if a.mem.Region().Bytes != nil {
		t.Error("the arena is closed and has its memory")
	}
}

// retired checks that an arena is out of use for this reason, and that its memory is still there.
func retired(t *testing.T, a *arena, want string) {
	t.Helper()
	for range 2 {
		if err := a.close(); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("closing the arena: %v, want %q", err, want)
		}
	}
	mem := a.mem.Region().Bytes
	if len(mem) == 0 {
		t.Fatal("its memory is gone")
	}
	mem[0], mem[len(mem)-1] = 1, 1 // or it crashes here
	if a.mem.Fault() == nil {
		t.Error("its stack still gives frames")
	}
	if d, err := onArenas("net_null70", []arenaUse{{a, 1, 1}}); err == nil {
		d.Close()
		t.Error("another device got it")
	}
	copying(t, "net_null70")
}

func use(a *arena) []arenaUse { return []arenaUse{{a, 1, 1}} }

// Two devices share two arenas, one of them with a queue in one and only a send queue in the other,
// and close in either order, again and again.
func TestArenaForTwoDevices(t *testing.T) {
	a, b := anArena(t, 1024), anArena(t, 1024)
	for round := range 20 {
		first, err := onArenas("net_null60", []arenaUse{{a, 1, 1}, {b, 1, 1}})
		if err != nil {
			t.Fatal(err)
		}
		if err := a.close(); err == nil || !strings.Contains(err.Error(), "1 devices") {
			t.Fatalf("closed under a device: %v", err)
		}
		second, err := onArenas("net_null61", []arenaUse{{a, 1, 1}, {b, 0, 1}})
		if err != nil {
			t.Fatal(err)
		}
		if want := 1024 - 2*(arenaDepth+driverAhead+arenaDepth+spare); a.free != want {
			t.Fatalf("%d frames are free, want %d", a.free, want)
		}
		if want := 1024 - (arenaDepth + driverAhead + arenaDepth + spare) - (arenaDepth + spare); b.free != want {
			t.Fatalf("%d frames of the second are free, want %d", b.free, want)
		}
		// What they say of themselves. This does not show that a card spreads its packets.
		if first.Info().RxQueues != 2 || !first.Capabilities().RSS || second.Info().RxQueues != 1 || second.Info().TxQueues != 2 {
			t.Fatalf("queues: %d, and %d and %d", first.Info().RxQueues, second.Info().RxQueues, second.Info().TxQueues)
		}
		if first.Tx(0) != nil || first.Rx(0) != nil || first.TxQueue(0) != nil {
			t.Fatal("it has a queue, which nothing can use yet")
		}
		both := []*Device{first, second}
		if round%2 == 1 {
			slices.Reverse(both)
		}
		for _, d := range both {
			if err := d.Close(); err != nil {
				t.Fatalf("round %d: %v", round, err)
			}
			if err := d.Close(); err != nil {
				t.Fatalf("closing again: %v", err)
			}
		}
	}
	whole(t, a)
	whole(t, b)
	copying(t, "net_null60")
}

// Open fails at each step. Until a receive queue has an arena's mempool, and again once the port
// can be closed, nothing is left of it. In between the driver may remember that arena, and its memory stays. The
// device's other arenas go on, and the one that failed opens on another arena with other frames, and to copy.
func TestArenaOpenFails(t *testing.T) {
	uses := func(as []*arena) []arenaUse { return []arenaUse{{as[0], 1, 1}, {as[1], 0, 1}, {as[2], 1, 1}} }
	three := func() (as []*arena) {
		for range 3 {
			as = append(as, anArena(t, 512))
		}
		return as
	}
	var steps []string
	as := three()
	FailAt(t, func(step string, _ int) error { steps = append(steps, step); return nil })
	d, err := onArenas("net_null62", uses(as))
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	for _, a := range as {
		whole(t, a)
	}
	want := []string{"attach 0", "attach 1", "attach 2", "configure", "setup tx 0", "setup tx 1", "setup tx 2", "setup rx 0", "setup rx 1", "start", "link", "stop", "close", "remove"}
	if !slices.Equal(steps, want) {
		t.Fatalf("steps %q, want %q", steps, want)
	}
	for _, fail := range want[:11] {
		t.Run(fail, func(t *testing.T) {
			boom := errors.New("made to fail")
			as := three()
			// Each arena has another device as well, for all of this.
			FailAt(t, nil)
			var beside []*Device
			for i, a := range as {
				d, err := onArenas(fmt.Sprintf("net_null%d", 160+i), use(a))
				if err != nil {
					t.Fatal(err)
				}
				beside = append(beside, d)
			}
			FailAt(t, func(step string, _ int) error {
				if step == "configure" || step == "start" || strings.HasPrefix(step, "setup") {
					if err := as[0].close(); err == nil {
						t.Errorf("the arena closed during %s", step)
					}
				}
				if step == fail {
					return boom
				}
				return nil
			})
			d, err := onArenas("net_null62", uses(as))
			if d != nil || !errors.Is(err, boom) {
				t.Fatalf("%v, %v", d, err)
			}
			FailAt(t, nil)
			dirty := strings.HasPrefix(fail, "setup rx")
			if dirty != strings.Contains(err.Error(), "half set up") {
				t.Errorf("the error is %v", err)
			}
			// The first was given at the first receive queue, the last at the second, and the one in between only sends.
			for i, a := range as {
				ended := dirty && (i == 0 || i == 2 && fail == "setup rx 1")
				// The device beside it did nothing wrong, and is told who did.
				if err := beside[i].Close(); (err != nil) != ended || ended && !(strings.Contains(err.Error(), "net_null62") && strings.Contains(err.Error(), boom.Error())) {
					t.Errorf("the device beside it in arena %d: %v", i, err)
				}
				if ended {
					retired(t, a, "half set up")
				} else {
					whole(t, a)
				}
			}
			other, err := newArena(512, 4096, -1)
			if err != nil {
				t.Fatal(err)
			}
			d, err = onArenas("net_null62", use(other), WithFrameSize(4096))
			if err != nil {
				t.Fatalf("on another arena: %v", err)
			}
			if err := d.Close(); err != nil {
				t.Fatal(err)
			}
			whole(t, other)
			copying(t, "net_null62")
		})
	}
}

// A driver breaks the rules while it has an arena. Closing the device says so, the memory stays, and the
// device itself can be used again, as it has closed. An arena beside it is not harmed.
func TestArenaDriverBreaksARule(t *testing.T) {
	for name, c := range map[string]struct {
		do   func(a *eal.Arena)
		want string
	}{
		"it keeps a frame":                      {func(a *eal.Arena) { a.Take(1) }, "has not freed all"},
		"it frees one twice":                    {func(a *eal.Arena) { v, _ := a.Take(1); a.Give(v); a.Give(v) }, "a buffer that the port did not have"},
		"it gives one back twice and keeps one": {func(a *eal.Arena) { v, _ := a.Take(2); a.Give([]uint64{v[1], v[1]}) }, "a buffer that the port did not have"},
		"it takes too many":                     {func(a *eal.Arena) { v, _ := a.Take(arenaDepth + driverAhead + 1); a.Give(v) }, "more buffers than the port has booked"},
		"it frees what is not a buffer":         {func(a *eal.Arena) { a.Take(1); a.Give([]uint64{8}) }, "not one of the arena's"},
		"it uses a thread of its own": {func(a *eal.Arena) {
			done := make(chan bool)
			go func() { a.Take(1); close(done) }()
			<-done
		}, "thread of its own"},
	} {
		t.Run(name, func(t *testing.T) {
			a, healthy := anArena(t, 512), anArena(t, 512)
			d, err := onArenas("net_null64", []arenaUse{{a, 1, 1}, {healthy, 1, 1}})
			if err != nil {
				t.Fatal(err)
			}
			d.arenas.hold.Test(func() { c.do(a.mem) })
			if err := d.Close(); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("Close: %v, want %q", err, c.want)
			}
			retired(t, a, c.want)
			whole(t, healthy)
			copying(t, "net_null64")
		})
	}
}

// A driver's own thread takes and frees right before the port is stopped, closed or removed. It gets nothing, and
// the arena is out of use, but the device is stopped, closed and removed all the same.
func TestArenaForeignThreadBeforeEachStep(t *testing.T) {
	for i, step := range []string{"stop", "close", "remove"} {
		a, name := anArena(t, 256), fmt.Sprintf("net_null%d", 40+i)
		d, err := onArenas(name, use(a))
		if err != nil {
			t.Fatal(err)
		}
		met := false
		FailAt(t, func(s string, _ int) error {
			if s != step {
				return nil
			}
			met = true
			done := make(chan struct{})
			go func() {
				defer close(done)
				if _, ok := a.mem.Take(1); ok {
					t.Error("it got a buffer")
				}
				a.mem.Give([]uint64{a.mem.Region().VA})
			}()
			<-done
			return nil
		})
		if err := d.Close(); err == nil || !strings.Contains(err.Error(), "thread of its own") || !met {
			t.Errorf("%s: %v", step, err)
		}
		FailAt(t, nil)
		retired(t, a, "thread of its own")
		copying(t, name)
	}
}

// Such a thread at any moment around the whole of it. When it starts is left to chance, and it may be after Close.
func TestArenaForeignThreadWhileClosing(t *testing.T) {
	for range 10 {
		a := anArena(t, 256)
		d, err := onArenas("net_null68", use(a))
		if err != nil {
			t.Fatal(err)
		}
		on, end := make(chan struct{}), make(chan struct{})
		var wg sync.WaitGroup
		for i := range 2 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-on
				for {
					if i == 0 {
						if _, ok := a.mem.Take(1); ok {
							t.Error("it got a buffer")
						}
					} else {
						a.mem.Give([]uint64{a.mem.Region().VA})
					}
					select {
					case <-end:
						return
					default:
					}
				}
			}()
		}
		close(on)
		if err := d.Close(); err != nil && !strings.Contains(err.Error(), "thread of its own") {
			t.Error(err)
		}
		for a.mem.Fault() == nil { // it may only start now, and the arena must not be closed before
			runtime.Gosched()
		}
		close(end)
		wg.Wait()
		retired(t, a, "thread of its own")
	}
}

// What a real driver receives in one device is sent by another, in the same frames, with queues of both in two
// arenas. Then everything is back.
func TestArenaDevicesForward(t *testing.T) {
	arenas := []*arena{anArena(t, 1024), anArena(t, 1024)}
	var ds []*Device
	for i := range 2 {
		d, err := onArenas(fmt.Sprintf("net_null%d", 62+i), []arenaUse{{arenas[0], 1, 1 + i}, {arenas[1], 1, 1}})
		if err != nil {
			t.Fatal(err)
		}
		ds = append(ds, d)
	}
	if p := ds[1].arenas.places; p[0].Rx.Number() != 0 || p[0].Tx[1].Number() != 1 || p[1].Rx.Number() != 1 || p[1].Tx[0].Number() != 2 {
		t.Fatal("a queue has the wrong number on its device")
	}
	for i, a := range arenas {
		packets := make([]uint32, 256)
		for round := range 2000 {
			from, to := ds[round%2].arenas.places[i], ds[1-round%2].arenas.places[i]
			n, _, f := from.Rx.Receive(packets[:eal.PacketBurst*(1+round%8)])
			if f != nil || n != eal.PacketBurst*(1+round%8) {
				t.Fatalf("round %d: received %d, %v", round, n, f)
			}
			sent, bad, _, f := to.Tx[round/2%len(to.Tx)].Send(packets[:n])
			if f != nil || bad != -1 || sent != n {
				t.Fatalf("round %d: sent %d of %d, %d, %v", round, sent, n, bad, f)
			}
		}
		if f := a.mem.Audit(); f != nil {
			t.Fatal(f)
		}
	}
	for _, d := range ds {
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
	}
	for _, a := range arenas {
		whole(t, a)
	}
}

// The driver does not stop, or does not close. All frames look as if they were back, and still the
// memory stays, and this process does not touch the device again, not even to copy.
func TestArenaDeviceDoesNotClose(t *testing.T) {
	for i, step := range []string{"stop", "close"} {
		t.Run(step, func(t *testing.T) {
			name := once(fmt.Sprintf("net_null%d", 80+i))
			a, b := anArena(t, 512), anArena(t, 512)
			d, err := onArenas(name, use(a))
			if err != nil {
				t.Fatal(err)
			}
			FailAt(t, func(s string, _ int) error {
				if s == step {
					return errors.New("made to fail")
				}
				return nil
			})
			if err := d.Close(); err == nil || !strings.Contains(err.Error(), "made to fail") {
				t.Errorf("Close: %v", err)
			}
			FailAt(t, nil)
			if a.mem.Level() != a.frames {
				t.Fatalf("%d frames are back", a.mem.Level())
			}
			retired(t, a, "made to fail")
			for _, n := range []string{name, name + ",size=60"} {
				if d, err := onArenas(n, use(b)); err == nil || !strings.Contains(err.Error(), "did not close") {
					d.Close()
					t.Errorf("%s opened on an arena: %v", n, err)
				}
				if d, err := Open(n, WithoutHugePages(256)); err == nil || !strings.Contains(err.Error(), "did not close") {
					d.Close()
					t.Errorf("%s opened to copy: %v", n, err)
				}
			}
			whole(t, b)
		})
	}
}

// The driver says that it did not stop, and then closes as if nothing had been. That it closed does not
// make up for it.
func TestArenaDeviceClosesAfterAFailedStop(t *testing.T) {
	a := anArena(t, 512)
	name := once("net_null82")
	d, err := onArenas(name, use(a))
	if err != nil {
		t.Fatal(err)
	}
	FailAt(t, func(s string, _ int) error {
		if s != "stop" {
			return nil
		}
		if err := d.arenas.hold.Stop(d.port); err != nil {
			t.Error(err)
		}
		return errors.New("made to fail")
	})
	if err := d.Close(); err == nil || !strings.Contains(err.Error(), "made to fail") || strings.Contains(err.Error(), "dpdk: close") {
		t.Errorf("Close: %v, want only the stop to have failed", err)
	}
	FailAt(t, nil)
	if _, there := eal.PortOf(name); there {
		t.Fatal("the port did not close")
	}
	retired(t, a, "made to fail")
	if d, err := Open(name, WithoutHugePages(256)); err == nil || !strings.Contains(err.Error(), "did not close") {
		d.Close()
		t.Errorf("it opened to copy: %v", err)
	}
}

// worker is a pretend card whose receive lasts until it is told to end.
type worker struct{ in, end chan bool }

func (w worker) Receive(int, []uint64) int { w.in <- true; <-w.end; return 0 }
func (w worker) Send(int, []uint64) int    { return 0 }

// A worker is still in a call when a device of its arena is closed. That costs the arena. If the call ends soon,
// the device stops and closes all the same, and can be used again. If it does not, the driver was never asked to
// stop: then no memory that the device has is given back, and the device is not used again.
func TestArenaCloseWhileAWorkerIsAtWork(t *testing.T) {
	for i, soon := range []bool{true, false} {
		t.Run(fmt.Sprintf("soon=%v", soon), func(t *testing.T) {
			name := once(fmt.Sprintf("net_null%d", 92+i))
			a, beside := anArena(t, 512), anArena(t, 512)
			d, err := onArenas(name, []arenaUse{{a, 1, 1}, {beside, 1, 1}})
			if err != nil {
				t.Fatal(err)
			}
			w := worker{make(chan bool), make(chan bool)}
			place, err := a.mem.Book(eal.Port(fakeport.Driven(0, w)), eal.Booking{Rx: 1, RxMost: 1})
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan bool)
			go func() { place.Rx.Receive(make([]uint32, 64)); done <- true }()
			<-w.in
			if soon {
				go func() {
					for a.mem.Fault() == nil {
						runtime.Gosched()
					}
					w.end <- true
				}()
			}
			err = d.Close()
			if !soon {
				w.end <- true
			}
			<-done
			if err == nil || !strings.Contains(err.Error(), "at the same time") {
				t.Errorf("Close: %v", err)
			}
			if _, there := eal.PortOf(name); there == soon {
				t.Errorf("the port is still there: %v", there)
			}
			a.mem.Unbook(place)
			retired(t, a, "at the same time")
			if soon {
				whole(t, beside)
				copying(t, name)
				return
			}
			if !strings.Contains(err.Error(), "not done") {
				t.Errorf("Close: %v", err)
			}
			retired(t, beside, "not done")
			if d, err := Open(name, WithoutHugePages(256)); err == nil || !strings.Contains(err.Error(), "did not close") {
				d.Close()
				t.Errorf("it opened to copy: %v", err)
			}
		})
	}
}

// The port goes away right before DPDK is asked to stop it or to close it. DPDK then says that there is no
// such device, which tells nothing about what became of the memory. All frames are back, and still the memory
// stays, the device is not used again, and it is not removed through the handle from before.
func TestArenaPortIsGone(t *testing.T) {
	for i, step := range []string{"stop", "close"} {
		t.Run(step, func(t *testing.T) {
			name := once(fmt.Sprintf("net_null%d", 84+i))
			a := anArena(t, 512)
			d, err := onArenas(name, use(a))
			if err != nil {
				t.Fatal(err)
			}
			var steps []string
			FailAt(t, func(s string, _ int) error {
				steps = append(steps, s)
				if s == step {
					if err := errors.Join(d.arenas.hold.Stop(d.port), d.arenas.hold.Close(d.port)); err != nil {
						t.Error(err)
					}
				}
				return nil
			})
			if err := d.Close(); err == nil || !strings.Contains(err.Error(), "No such device") || !strings.Contains(err.Error(), "dpdk: "+step+":") {
				t.Errorf("Close: %v, want the %s to have failed", err, step)
			}
			FailAt(t, nil)
			if slices.Contains(steps, "remove") {
				t.Error("it was removed")
			}
			if a.mem.Level() != a.frames {
				t.Fatalf("%d frames are back", a.mem.Level())
			}
			retired(t, a, "No such device")
			if d, err := Open(name, WithoutHugePages(256)); err == nil || !strings.Contains(err.Error(), "did not close") {
				d.Close()
				t.Errorf("it opened to copy: %v", err)
			}
		})
	}
}

// The port goes away, and DPDK gives its number to another device. Closing the first one leaves that alone.
func TestArenaPortHasAnotherDevice(t *testing.T) {
	a, b := anArena(t, 512), anArena(t, 512)
	// The last one is not started, or DPDK itself would refuse to close it.
	for i, uses := range [][]arenaUse{nil, use(b), nil} {
		d, err := onArenas(once(fmt.Sprintf("net_null%d", 110+i)), use(a))
		if err != nil {
			t.Fatal(err)
		}
		if err := errors.Join(d.arenas.hold.Stop(d.port), d.arenas.hold.Close(d.port)); err != nil {
			t.Fatal(err)
		}
		var next *Device
		if uses != nil {
			next, err = onArenas(fmt.Sprintf("net_null%d", 115+i), uses)
		} else {
			next, err = Open(fmt.Sprintf("net_null%d", 115+i), WithoutHugePages(256))
		}
		if err != nil {
			t.Fatal(err)
		}
		if next.port != d.port {
			t.Fatalf("the next device is port %d, and not %d again", next.port, d.port)
		}
		if i == 2 {
			if err := eal.Stop(next.port); err != nil {
				t.Fatal(err)
			}
			d.started = false
		}
		if err := d.Close(); err == nil || !strings.Contains(err.Error(), "No such device") {
			t.Errorf("closing the first one: %v", err)
		}
		if _, err := next.PortStats(); err != nil {
			t.Errorf("the next device after that: %v", err)
		}
		retired(t, a, "No such device")
		if err := next.Close(); err != nil {
			t.Errorf("closing the next one: %v", err)
		}
		a = anArena(t, 512)
	}
	whole(t, a)
	whole(t, b)
}

// When a port does not stop as it should, its buffers may be back while the card still writes to them. So the arena ends
// in the same step, and not only when the device is done with closing: another one could have taken them by then.
func TestArenaEndsWithTheFailedStep(t *testing.T) {
	for i, step := range []string{"stop", "close"} {
		a := anArena(t, 1024)
		d, err := onArenas(once(fmt.Sprintf("net_null%d", 860+i)), use(a))
		if err != nil {
			t.Fatal(err)
		}
		hold := d.arenas.hold
		if err := errors.Join(hold.Stop(d.port), hold.Close(d.port)); err != nil {
			t.Fatal(err)
		}
		if a.mem.Fault() != nil {
			t.Fatal("it has ended before anything went wrong")
		}
		call := map[string]func(eal.Port) error{"stop": hold.Stop, "close": hold.Close}[step]
		if err := call(d.port); err == nil || !strings.Contains(err.Error(), "No such device") {
			t.Fatalf("%s: %v", step, err)
		}
		if a.mem.Fault() == nil {
			t.Errorf("after a failed %s the arena still gives buffers", step)
		}
		if _, err := onArenas(fmt.Sprintf("net_null%d", 864+i), use(a)); err == nil || !strings.Contains(err.Error(), "did not start or stop") {
			t.Errorf("another device after a failed %s: %v", step, err)
		}
		if err := d.Close(); err == nil {
			t.Error("Close says nothing")
		}
		retired(t, a, "No such device")
	}
}

// The port was closed by somebody else, and its number is another device's. The queues that the first one still has
// neither send nor receive on that.
func TestArenaQueueOfAnotherDevice(t *testing.T) {
	for i, receive := range []bool{false, true} {
		a, b := anArena(t, 512), anArena(t, 512)
		d, err := onArenas(once(fmt.Sprintf("net_null%d", 870+i)), use(a))
		if err != nil {
			t.Fatal(err)
		}
		if err := errors.Join(d.arenas.hold.Stop(d.port), d.arenas.hold.Close(d.port)); err != nil {
			t.Fatal(err)
		}
		next, err := onArenas(fmt.Sprintf("net_null%d", 874+i), use(b))
		if err != nil {
			t.Fatal(err)
		}
		if next.port != d.port {
			t.Fatalf("the next device is port %d, and not %d again", next.port, d.port)
		}
		var n int
		var f *eal.Fault
		if receive {
			n, _, f = d.arenas.places[0].Rx.Receive(make([]uint32, 64))
		} else {
			frames := make([]uint32, 1)
			if n, f := a.mem.Alloc(frames); n != 1 || f != nil {
				t.Fatal(n, f)
			}
			a.mem.Packets()[frames[0]].Length = 60
			n, _, _, f = d.arenas.places[0].Tx[0].Send(frames)
		}
		if n != 0 || f == nil || f.Reason != eal.FaultGone {
			t.Errorf("receive %v on the old queue: %d packets, %v", receive, n, f)
		}
		if s, err := next.PortStats(); err != nil || s.OutPackets != 0 || s.InPackets != 0 {
			t.Errorf("the next device had packets: %+v, %v", s, err)
		}
		if err := d.Close(); err == nil {
			t.Error("Close says nothing")
		}
		if err := next.Close(); err != nil {
			t.Error(err)
		}
		whole(t, b)
	}
}

// A device that is open is not opened again, and the attempt changes nothing: it keeps its mode, and works. Closed, it
// can be opened. With and without an arena, for the first and for the second.
func TestOpenTwice(t *testing.T) {
	a, b := anArena(t, 512), anArena(t, 512)
	kinds := map[string]func(*arena) (*Device, error){
		"copying": func(*arena) (*Device, error) { return Open("net_null890", WithoutHugePages(256), WithPromiscuous()) },
		"arena":   func(a *arena) (*Device, error) { return onArenas("net_null890", use(a), WithPromiscuous()) },
	}
	for one, first := range kinds {
		for two, second := range kinds {
			d, err := first(a)
			if err != nil {
				t.Fatal(err)
			}
			modes := 0
			FailAt(t, func(string, int) error { modes++; return nil })
			again, err := second(b)
			FailAt(t, nil)
			if err == nil || !strings.Contains(err.Error(), "already open") {
				again.Close()
				t.Errorf("%s, then %s: %v", one, two, err)
			}
			if modes != 0 {
				t.Errorf("%s, then %s: the second one came as far as %d steps", one, two, modes)
			}
			if err := d.Close(); err != nil {
				t.Errorf("%s, then %s: %v", one, two, err)
			}
		}
	}
	whole(t, a)
	whole(t, b)
}

// A device that is made of others could take over one that has an arena, by its name or its port's number. So only one of
// the two kinds is open, whichever came first, and it goes on working. Without an arena everything is as it was.
func TestArenaApartFromBonds(t *testing.T) {
	a := anArena(t, 512)
	refused := func(what string, d *Device, err error) {
		t.Helper()
		if !errors.Is(err, packetio.ErrUnsupported) || !strings.Contains(err.Error(), "made of other devices") {
			t.Errorf("%s: %v", what, err)
		}
		d.Close()
	}
	d, err := onArenas("net_null891", use(a))
	if err != nil {
		t.Fatal(err)
	}
	for _, args := range []string{"net_bonding891,mode=1,member=net_null891", fmt.Sprintf("net_bonding891,mode=1,member=%d", d.port),
		"net_failsafe891,dev(net_null891)"} {
		over, err := Open(args, WithoutHugePages(256))
		refused(args, over, err)
	}
	frames := make([]uint32, 64)
	n, _, f := d.arenas.places[0].Rx.Receive(frames)
	if n == 0 || f != nil {
		t.Errorf("the open one received %d packets, %v", n, f)
	}
	if f := a.mem.Release(frames[:n]); f != nil {
		t.Error(f)
	}
	if err := d.Close(); err != nil {
		t.Error(err)
	}

	// One with members that has an arena itself is refused before DPDK makes it.
	d, err = onArenas("net_failsafe893,dev(net_null891)", use(a))
	refused("a failsafe device with an arena", d, err)
	if name := eal.MadeOfOthers(); name != "" {
		t.Errorf("DPDK has %s", name)
	}

	// Beside one that copies it is not refused. From its first step on none opens with an arena, also after it did not
	// open: it has no member here, so DPDK does not configure it, but DPDK still has it.
	other, err := Open("net_null896", WithoutHugePages(256))
	if err != nil {
		t.Fatal(err)
	}
	const members = "net_bonding892,mode=1,member=net_null899"
	steps := 0
	FailAt(t, func(string, int) error {
		if steps++; steps == 1 {
			d, err := onArenas("net_null897", use(a))
			refused("while the bond opens", d, err)
		}
		return nil
	})
	if bond, err := Open(members, WithoutHugePages(256)); steps == 0 || err == nil || errors.Is(err, packetio.ErrUnsupported) {
		bond.Close()
		t.Errorf("beside one that copies: %v, %d steps", err, steps)
	}
	FailAt(t, nil)
	if err := other.Close(); err != nil {
		t.Error(err)
	}
	d, err = onArenas("net_null897", use(a))
	refused("after the bond did not open", d, err)
	if port, ok := eal.PortOf(members); !ok {
		t.Fatal("DPDK does not have the bond")
	} else if err := eal.Remove(eal.Handle(port)); err != nil {
		t.Fatal(err)
	}
	forget(members)
	d, err = onArenas("net_null897", use(a))
	if err != nil {
		t.Fatalf("after the bond: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Error(err)
	}
	whole(t, a)
}

// Somebody opens a device while it closes, and that fails. The device is not opened again.
func TestOpenWhileACloseFails(t *testing.T) {
	a := anArena(t, 512)
	name := once("net_null898")
	d, err := onArenas(name, use(a))
	if err != nil {
		t.Fatal(err)
	}
	second := make(chan error, 1)
	var one sync.Once
	FailAt(t, func(step string, _ int) error {
		if step != "close" {
			return nil
		}
		one.Do(func() {
			go func() {
				again, err := Open(name, WithoutHugePages(256))
				again.Close()
				second <- err
			}()
			time.Sleep(100 * time.Millisecond) // it waits, or it is through
		})
		return errors.New("for the test")
	})
	if err := d.Close(); err == nil {
		t.Error("Close says nothing")
	}
	if err := <-second; err == nil || !strings.Contains(err.Error(), "did not close") {
		t.Errorf("the second one: %v", err)
	}
	FailAt(t, nil)
	retired(t, a, "for the test")
}

// Several goroutines open and close the same device. Whoever comes second is refused, and at the end it opens.
func TestOpenAndCloseAtOnce(t *testing.T) {
	for _, arenas := range []bool{false, true} {
		var all sync.WaitGroup
		var opened, have atomic.Int32
		const name = "net_null893"
		for range 4 {
			var uses []arenaUse
			var a *arena
			if arenas {
				a = anArena(t, 512)
				uses = use(a)
			}
			all.Add(1)
			go func() {
				defer all.Done()
				for range 50 {
					var d *Device
					var err error
					if arenas {
						d, err = onArenas(name, uses)
					} else {
						d, err = Open(name, WithoutHugePages(256), WithFrames(512), WithRxDepth(arenaDepth), WithTxDepth(arenaDepth))
					}
					if err != nil {
						if !strings.Contains(err.Error(), "already open") {
							t.Errorf("arenas %v: %v", arenas, err)
						}
						continue
					}
					opened.Add(1)
					if n := have.Add(1); n != 1 {
						t.Errorf("arenas %v: %d have it", arenas, n)
					}
					runtime.Gosched()
					have.Add(-1)
					if err := d.Close(); err != nil {
						t.Errorf("arenas %v: closing: %v", arenas, err)
					}
				}
				if arenas {
					if err := a.close(); err != nil {
						t.Error(err)
					}
				}
			}()
		}
		all.Wait()
		if opened.Load() == 0 {
			t.Error("nobody opened it")
		}
		copying(t, name)
	}
}

// A port that does not start has sent nothing, so of its arenas only those end that it receives into.
func TestArenaAfterAFailedStart(t *testing.T) {
	a, b := anArena(t, 1024), anArena(t, 1024)
	d, err := onArenas(once("net_null894"), []arenaUse{{a, 1, 1}, {b, 0, 1}})
	if err != nil {
		t.Fatal(err)
	}
	hold := d.arenas.hold
	if err := errors.Join(hold.Stop(d.port), hold.Close(d.port)); err != nil {
		t.Fatal(err)
	}
	if err := hold.Start(d.port); err == nil {
		t.Fatal("a port that is gone has started")
	}
	if a.mem.Fault() == nil || b.mem.Fault() != nil {
		t.Errorf("the arena to receive into: %v; the one to send from: %v", a.mem.Fault(), b.mem.Fault())
	}
	d.Close()
}

// The longest packet that a device sends has its MTU, the Ethernet header and two tags.
func TestArenaSendKnowsTheMTU(t *testing.T) {
	a := anArena(t, 1024)
	for _, mtu := range []int{1000, 1500} {
		d, err := onArenas("net_null895", use(a), WithMTU(mtu))
		if err != nil {
			t.Fatal(err)
		}
		tx, frames := d.arenas.places[0].Tx[0], make([]uint32, 1)
		for _, c := range []struct{ length, sent int }{{16, 0}, {17, 1}, {mtu + 22, 1}, {mtu + 23, 0}} {
			if n, f := a.mem.Alloc(frames); n != 1 || f != nil {
				t.Fatal(n, f)
			}
			a.mem.Packets()[frames[0]].Length = uint16(c.length)
			n, bad, _, f := tx.Send(frames)
			if n != c.sent || bad != c.sent*-1 || f != nil {
				t.Errorf("MTU %d, %d bytes: sent %d, bad %d, %v", mtu, c.length, n, bad, f)
			}
			if n == 0 {
				a.mem.Release(frames)
			}
		}
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	}
	whole(t, a)
}

// DPDK knows a device that Open did not bring up, so with which arguments it works is not known here.
func TestArenaDeviceFromElsewhere(t *testing.T) {
	a := anArena(t, 512)
	if _, err := eal.Probe("net_null880,size=80"); err != nil {
		t.Fatal(err)
	}
	if d, err := onArenas("net_null880,size=64", use(a)); !errors.Is(err, packetio.ErrUnsupported) || !strings.Contains(err.Error(), "in another way") {
		d.Close()
		t.Errorf("it opened: %v", err)
	}
	whole(t, a)
	copying(t, "net_null880")
}

// A device that has its own memory closes without an error when its port is gone, as ever.
func TestCopyingPortIsGone(t *testing.T) {
	anArena(t, 64).close() // for the environment
	d, err := Open("net_null89", WithoutHugePages(256))
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(eal.Stop(d.port), eal.Close(d.port)); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	copying(t, "net_null89")
}

// A device that is not to be used again is known by its address, however that is written.
func TestAbandonedDevices(t *testing.T) {
	leavesDevices(t)
	why := errors.New("made to fail")
	for _, c := range []struct {
		left, open string
		same       bool
	}{
		{"0000:fa:00.0", "0000:fa:00.0", true},
		{"0000:fa:01.0", "fa:01.0", true},
		{"0000:fa:02.0", "0000:FA:02.0", true},
		{"FA:03.0,x=1", "0000:fa:03.0,y=2", true},
		{"000A:FA:04.0", "000a:fa:04.0", true},
		{"000a:fa:05.0", "fa:05.0", false},
		{"0000:fa:06.0", "0000:fa:06.1", false},
		{"net_nullA0,x=1", "net_nullA0", true},
		{"net_nullB0", "net_nullb0", false},
	} {
		if err := abandoned(c.open); err != nil {
			t.Errorf("%s before: %v", c.open, err)
		}
		abandon(c.left, why)
		if err := abandoned(c.open); errors.Is(err, why) != c.same {
			t.Errorf("%s was left, and %s: %v", c.left, c.open, err)
		}
	}
}

// A device that is made of others could bring back one that was left. So none is opened any more, whatever it says
// its members are, and also if it is there already. Any other device can be.
func TestAbandonedDeviceAsAMember(t *testing.T) {
	anArena(t, 64).close() // for the environment
	groups := []string{"net_bonding7,mode=1", "net_failsafe7,dev(net_null90)", "net_failsafe7,fd(7)", "net_vdev_netvsc7,iface=x"}
	for _, g := range groups {
		if err := abandoned(g); err != nil {
			t.Errorf("%s, and nothing was left: %v", g, err)
		}
	}
	const there = "net_failsafe8,dev(net_null91),mac=02:00:00:00:00:08"
	port, err := eal.Probe(there)
	if err != nil {
		t.Fatal(err)
	}
	defer eal.Remove(eal.Handle(port))
	abandon("0000:fa:07.0", errors.New("made to fail"))
	for _, g := range append(groups, there) {
		d, err := Open(g, WithoutHugePages(256))
		if !errors.Is(err, packetio.ErrUnsupported) || !strings.Contains(err.Error(), "0000:fa:07.0") || !strings.Contains(err.Error(), "Restart") {
			d.Close()
			t.Errorf("%s: %v", g, err)
		}
	}
	copying(t, "net_null90")
}

// A port that did not start is stopped and closed, and that may go well. The memory stays all the same, and the
// device can be opened again.
func TestArenaPortDoesNotStart(t *testing.T) {
	a := anArena(t, 512)
	d, err := onArenas("net_null120", use(a))
	if err != nil {
		t.Fatal(err)
	}
	d.arenas.startErr = errors.New("made to fail")
	if err := d.Close(); err == nil || !strings.Contains(err.Error(), "did not start: made to fail") {
		t.Errorf("Close: %v", err)
	}
	retired(t, a, "did not start")
	copying(t, "net_null120")
}

// DPDK has room for a number of kinds of mempool, and leaves out the last ones without an error. Ubuntu's plugins
// leave one place.
func TestDPDKHasItsMempools(t *testing.T) {
	anArena(t, 64).close() // for the environment
	names := fakeport.MempoolOps()
	ours := 0
	for _, n := range names {
		if strings.HasPrefix(n, "packetio") {
			ours++
		}
	}
	if ours != 1 || !slices.Contains(names, "ring_mp_mc") {
		t.Errorf("%d kinds are ours, want 1, of %q", ours, names)
	}
}

// A driver's own thread frees while Open waits for the link, after a start that went well.
func TestArenaFaultWhileWaitingForTheLink(t *testing.T) {
	a := anArena(t, 512)
	FailAt(t, func(s string, _ int) error {
		if s == "link" {
			a.mem.Give([]uint64{a.mem.Region().VA})
		}
		return nil
	})
	d, err := onArenas("net_null87", use(a))
	if err == nil {
		d.Close()
		t.Fatal("it opened")
	}
	if !strings.Contains(err.Error(), "thread of its own") {
		t.Error(err)
	}
	FailAt(t, nil)
	retired(t, a, "thread of its own")
	copying(t, "net_null87")
}

// A device with more arenas than it can hold at once is refused, and harms none of them.
func TestArenaTooManyForADevice(t *testing.T) {
	var as []*arena
	var uses []arenaUse
	for i := range 65 {
		a := anArena(t, 256)
		as = append(as, a)
		uses = append(uses, arenaUse{a, i % 2, 1 - i%2})
	}
	if d, err := onArenas("net_null88", uses); err == nil || !strings.Contains(err.Error(), "64 arenas") {
		d.Close()
		t.Errorf("65 arenas: %v", err)
	}
	d, err := onArenas("net_null88", uses[:64])
	if err != nil {
		t.Fatalf("64 arenas: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Error(err)
	}
	for _, a := range as {
		whole(t, a)
	}
}

// Of a driver's mistake and what came of it later, the arena names the mistake.
func TestArenaNamesTheFirstReason(t *testing.T) {
	a := anArena(t, 512)
	d, err := onArenas("net_null83", use(a))
	if err != nil {
		t.Fatal(err)
	}
	d.arenas.hold.Test(func() { a.mem.Take(1); a.mem.Give([]uint64{8}) })
	FailAt(t, func(s string, _ int) error {
		if s == "close" {
			return errors.New("made to fail")
		}
		return nil
	})
	if err := d.Close(); err == nil || !strings.Contains(err.Error(), "made to fail") {
		t.Errorf("Close: %v", err)
	}
	FailAt(t, nil)
	retired(t, a, "not one of the arena's")
	if err := a.close(); strings.Contains(err.Error(), "made to fail") {
		t.Errorf("the arena names what came later: %v", err)
	}
}

// Everyone closes at once.
func TestArenaClosedByMany(t *testing.T) {
	for range 20 {
		a := anArena(t, 512)
		d, err := onArenas("net_null66", use(a))
		if err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		for i := range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if i%2 == 0 {
					if err := d.Close(); err != nil {
						t.Error(err)
					}
				}
				if err := a.close(); err != nil && !strings.Contains(err.Error(), "devices use") {
					t.Error(err)
				}
			}()
		}
		wg.Wait()
		if err := a.close(); err != nil {
			t.Fatal(err)
		}
		if _, err := onArenas("net_null66", use(a)); !errors.Is(err, errArenaClosed) {
			t.Fatalf("a closed arena: %v", err)
		}
	}
}

// What cannot work is refused at Open, with the reason, and leaves the arena and the device as they were.
func TestArenaIsRefused(t *testing.T) {
	a, b := anArena(t, 512), anArena(t, 512)
	for _, c := range []struct {
		name, want string
		uses       []arenaUse
		opts       []Option
	}{
		{"too few frames", "need 1152 frames", use(a), []Option{WithTxDepth(512), WithRxDepth(512)}},
		{"two receive queues", "0 or 1 receive queue", []arenaUse{{a, 2, 1}}, nil},
		{"no queue", "at least one queue", []arenaUse{{a, 1, 1}, {b, 0, 0}}, nil},
		{"the same arena twice", "only once", []arenaUse{{a, 1, 1}, {a, 0, 1}}, nil},
		{"other frames", "frames of 4096", use(a), []Option{WithFrameSize(4096)}},
		{"a queue without an arena", "the device has 2", use(a), []Option{WithRxQueues(2)}},
		{"frames not spread", "WithPowerOfTwoFrames", use(a), []Option{WithPowerOfTwoFrames()}},
		{"a filter", "WithSteering", use(a), []Option{WithSteering(packetio.SteeringFilter{Match: packetio.MatchDstPort(17, 4789)})}},
		{"segmentation", "WithTSO", use(a), []Option{WithTSO()}},
		{"a number of frames", "WithFrames", use(a), []Option{WithFrames(512)}},
		{"several rings", "WithRingsPerQueue", use(a), []Option{WithRingsPerQueue(2)}},
		{"processors", "WithAffinity", use(a), []Option{WithAffinity(1)}},
	} {
		t.Run(c.name, func(t *testing.T) {
			d, err := onArenas("net_null67", c.uses, c.opts...)
			if err == nil {
				d.Close()
				t.Fatal("it opened")
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Errorf("%v, want %q", err, c.want)
			}
			copying(t, "net_null67")
		})
	}
	if d, err := onArenas("net_ring67", use(b)); err == nil {
		d.Close()
		t.Error("net_ring opened")
	}
	whole(t, a)
	whole(t, b)

	// What other devices have booked is not there for the next one, until they close.
	shared := anArena(t, 640)
	var open []*Device
	for i := range 2 {
		d, err := onArenas(fmt.Sprintf("net_null%d", 65+i), use(shared))
		if err != nil {
			t.Fatal(err)
		}
		open = append(open, d)
	}
	if d, err := onArenas("net_null67", use(shared)); err == nil {
		d.Close()
		t.Error("the third device opened")
	} else if !strings.Contains(err.Error(), "need 256 frames of the arena, and 128 of its 640 are left") {
		t.Error(err)
	}
	for _, d := range open {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	}
	whole(t, shared)

	// As many devices as an arena takes is a limit and no fault.
	full := anArena(t, 512)
	var places []*eal.Place
	for i := range 64 {
		p, err := full.mem.Book(eal.Port(i), eal.Booking{Rx: 1, RxMost: 1})
		if err != nil {
			t.Fatal(err)
		}
		places = append(places, p)
	}
	if _, err := onArenas("net_null67", use(full)); err == nil || !strings.Contains(err.Error(), "64 ports") {
		t.Errorf("one device more: %v", err)
	}
	for _, p := range places {
		full.mem.Unbook(p)
	}
	whole(t, full)

	big := anArena(t, 4096)
	most, err := big.mem.Book(1, eal.Booking{Tx: eal.ArenaNumbers - 1, TxMost: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := onArenas("net_null67", use(big)); err == nil || !strings.Contains(err.Error(), "more than 253 queues") {
		t.Errorf("254 queues: %v", err)
	}
	big.mem.Unbook(most)
	whole(t, big)
}

// Without DPDK's environment there is no memory to be had. This has to be a process of its own, because in
// this one a test may have started it.
func TestArenaBeforeTheEnvironment(t *testing.T) {
	const alone = "PACKETIO_TEST_NO_ENVIRONMENT"
	if os.Getenv(alone) == "" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestArenaBeforeTheEnvironment$")
		cmd.Env = append(os.Environ(), alone+"=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		return
	}
	if _, err := newArena(512, 2048, -1); err == nil || !strings.Contains(err.Error(), "not started") {
		t.Errorf("%v", err)
	}
}

// A device that goes wrong says so once, however many arenas it costs.
func TestArenaSaysItOnce(t *testing.T) {
	a, b := anArena(t, 512), anArena(t, 512)
	d, err := onArenas(once("net_null75"), []arenaUse{{a, 1, 1}, {b, 0, 1}}, WithTxQueues(2))
	if err != nil {
		t.Fatal(err)
	}
	boom := errors.New("made to fail")
	FailAt(t, func(s string, _ int) error {
		if s == "stop" {
			return boom
		}
		return nil
	})
	err = d.Close()
	if !errors.Is(err, boom) || strings.Count(err.Error(), boom.Error()) != 1 {
		t.Errorf("%v", err)
	}
	retired(t, a, boom.Error())
	retired(t, b, boom.Error())
}

// What a device with an arena can do is done, and what it is said to do is what it does.
func TestArenaOptions(t *testing.T) {
	a := anArena(t, 512)
	d, err := onArenas("net_null74", use(a), WithPromiscuous(), WithChecksumOffload())
	if err != nil {
		t.Fatal(err)
	}
	if i := d.Info(); !i.Promiscuous || i.Steering == "" || i.Frames != 512 {
		t.Errorf("%+v", i)
	}
	if !d.arenas.booked[0].Checksums {
		t.Error("its receive queue does not say what the card finds")
	}
	if c := d.Capabilities(); d.NumRxQueues() != 0 || d.NumTxQueues() != 0 || d.Info().RxQueues != 1 || c.RSS || c.SharedRegion || c.HandsBackFrames {
		t.Errorf("one queue each way: %d, %d, %+v", d.NumRxQueues(), d.NumTxQueues(), c)
	}
	if c := d.Capabilities(); c.TxChecksumOffload || c.RxChecksumFlags {
		t.Errorf("it says that it does something about checksums, and net_null does not: %+v", c)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	whole(t, a)
}

// A device that is only half open takes back what it asked of its port. net_null has no such mode, and the drivers
// that have an arena and one are of cards, so this takes the port of another driver.
func TestArenaLeavesTheModeAlone(t *testing.T) {
	anArena(t, 64).close() // for the environment
	if os.Getenv("PACKETIO_VETH_TESTS") != "1" {
		t.Skip("needs PACKETIO_VETH_TESTS=1: it makes a tap device")
	}
	port, err := eal.Probe("net_tap9,iface=pioarena2")
	if err != nil {
		t.Skip(err)
	}
	defer eal.Remove(eal.Handle(port))
	d := &Device{port: port, handle: eal.Handle(port), arenas: &attachment{hold: eal.NewHold(port)}}
	if err := d.setPromiscuous(); err != nil || eal.PromiscuousNow(port) != 1 {
		t.Fatalf("%v, %d", err, eal.PromiscuousNow(port))
	}
	if err := d.closeOnArenas(); err != nil {
		t.Error(err)
	}
	if now := eal.PromiscuousNow(port); now != 0 {
		t.Errorf("promiscuous after it did not open: %d", now)
	}
}

// A device that would find too few free frames is refused before its driver starts, and harms nobody. Once the program
// has released some it opens.
func TestArenaTooFewFree(t *testing.T) {
	a := anArena(t, 1024)
	first, err := onArenas("net_null163", use(a))
	if err != nil {
		t.Fatal(err)
	}
	if a.shared() {
		t.Error("with one device it counts as shared")
	}
	held := make([]uint32, 1024)
	if n, f := a.mem.Alloc(held); f != nil || n < arenaDepth+driverAhead || a.mem.Level() != 0 {
		t.Fatal(n, f)
	}
	if f := a.mem.Release(held[:arenaDepth+driverAhead-1]); f != nil { // one is missing
		t.Fatal(f)
	}
	if d, err := onArenas("net_null164", use(a)); err == nil || !strings.Contains(err.Error(), "release some") {
		t.Fatalf("with %d free frames: %v, %v", a.mem.Level(), d, err)
	}
	if err := a.usable(); err != nil {
		t.Fatalf("the arena has ended: %v", err)
	}
	if _, f := a.mem.Recover(nil); f != nil {
		t.Fatal(f)
	}
	second, err := onArenas("net_null164", use(a))
	if err != nil {
		t.Fatal(err)
	}
	if !a.shared() {
		t.Error("with two devices it does not count as shared")
	}
	for _, d := range []*Device{first, second} {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	}
	whole(t, a)
}

// Not every variant of a driver may have an arena, and the null device is told how long its packets are.
func TestArenaVariants(t *testing.T) {
	for _, c := range []struct {
		driver, devargs string
		simd            int
		want            string
	}{
		{"net_ice", "0000:01:00.0", 128, ""},
		{"net_ice", "0000:01:00.0", 256, "force-max-simd-bitwidth=128"},
		{"net_i40e", "0000:01:00.0", 128, ""},
		{"net_i40e", "0000:01:00.0", 256, "force-max-simd-bitwidth=128"},
		{"net_ixgbe", "0000:01:00.0", 512, ""},
		{"mlx5_pci", "0000:01:00.0", 512, ""},
		{"mlx5_pci", "0000:01:00.0", 128, ""},
		{"mlx5_pci", "0000:01:00.0", 64, "rx_vec_en=0"},
		{"mlx5_pci", "0000:01:00.0,rx_vec_en=0", 64, ""},
		{"mlx5_pci", "0000:01:00.0,rx_vec_en=0,rx_vec_en=1", 64, "rx_vec_en=0"},
		{"mlx5_pci", "0000:01:00.0,mr_ext_memseg_en=0", 512, "single pages"},
		{"mlx5_pci", "0000:01:00.0,mr_mempool_reg_en=0", 512, "single pages"},
		{"mlx5_pci", "0000:01:00.0,mr_mempool_reg_en=1", 512, ""},
		{"net_null", "net_null0", 512, ""},
		{"net_null", "net_null0,size=1728,copy=1", 256, ""},
		{"net_null", "net_null0,copy=1,size=1729", 256, "have room for 1728"},
		{"net_null", "net_null0,size=0x800", 256, "have room for 1728"},
		{"net_null", "net_null0,size=many", 256, "have room for 1728"},
	} {
		err := arenaVariant(c.driver, c.devargs, c.simd, 2048)
		if (err == nil) != (c.want == "") || err != nil && !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s with %d bits: %v, want %q", c.devargs, c.simd, err, c.want)
		}
	}
	a := anArena(t, 512)
	if eal.SIMDBits() < 64 { // DPDK knows it once it runs
		t.Errorf("vectors of %d bits", eal.SIMDBits())
	}
	if d, err := onArenas("net_null165,size=2048,copy=1", use(a)); err == nil || !strings.Contains(err.Error(), "have room for") {
		t.Errorf("packets that are longer than a buffer: %v, %v", d, err)
	}
	whole(t, a)
}

// Some releases of DPDK have an mlx5 that must not receive into an arena with vectors.
func TestArenaMlx5Release(t *testing.T) {
	for v, ok := range map[[3]int]bool{
		{23, 11, 0}: false, {23, 11, 3}: false, {23, 11, 4}: true, {23, 11, 7}: true, {24, 3, 0}: false, {24, 7, 4}: false,
		{24, 11, 1}: false, {24, 11, 2}: true, {25, 3, 0}: true, {26, 11, 0}: true,
	} {
		if err := vectorsFixed("mlx5_pci", "0000:01:00.0", v); (err == nil) != ok {
			t.Errorf("%v: %v", v, err)
		}
		if err := vectorsFixed("mlx5_pci", "0000:01:00.0,rx_vec_en=0", v); err != nil {
			t.Errorf("%v without vectors: %v", v, err)
		}
		if err := vectorsFixed("net_ixgbe", "0000:01:00.0", v); err != nil {
			t.Errorf("%v with another card: %v", v, err)
		}
	}
	if v := eal.Version(); v[0] < 23 {
		t.Errorf("DPDK %v", v)
	}
}

// A failed Open leaves the device up with its arguments, and the next one with others would not get what it asks for.
func TestArenaOtherArguments(t *testing.T) {
	a := anArena(t, 512)
	name := once("net_null166")
	if d, err := onArenas(name+",size=80", []arenaUse{{a, 1, 9}}); err == nil {
		d.Close()
		t.Fatal("the arena is large enough")
	}
	if d, err := onArenas(name+",size=64", use(a)); err == nil || !strings.Contains(err.Error(), "size=80") {
		d.Close()
		t.Errorf("it opened with other arguments: %v", err)
	}
	for _, size := range []string{"80", "64"} { // closed properly it may have others
		d, err := onArenas(name+",size="+size, use(a))
		if err != nil {
			t.Fatal(err)
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
	}
	whole(t, a)
}

func second[T any](_ T, err error) error { return err }

// The first device comes up with DPDK itself. It needs a process of its own, where nothing has started DPDK yet.
func TestArenaFirstDeviceOtherArguments(t *testing.T) {
	const child = "PACKETIO_TEST_FIRST_DEVICE"
	if os.Getenv(child) == "" {
		if os.Geteuid() != 0 {
			t.Skip("needs root")
		}
		cmd := exec.Command(os.Args[0], "-test.run=^TestArenaFirstDeviceOtherArguments$", "-test.v")
		cmd.Env = append(os.Environ(), child+"=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Errorf("%v: %s", err, out)
		}
		return
	}
	for _, err := range []error{second(NewArena(0, -1)), second(NewArena(64, -2)), second(NewArena(64, -1, WithFrameSize(100)))} {
		if err == nil || eal.Started() {
			t.Fatalf("it is wrong whatever DPDK says, and must not start it: %v", err)
		}
	}
	if d, err := Open("net_null0,size=80", WithoutHugePages(256), WithMTU(1900)); err == nil {
		d.Close()
		t.Fatal("the frames are large enough")
	}
	a, err := NewArena(4096, -1)
	if errors.Is(err, packetio.ErrUnsupported) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	use := WithArenas(ArenaQueues{Arena: a, Rx: 1, Tx: 1})
	if d, err := Open("net_null0,size=64", use); err == nil || !strings.Contains(err.Error(), "size=80") {
		d.Close()
		t.Fatalf("it opened with other arguments: %v", err)
	}
	d, err := Open("net_null0,size=80", use)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(d.Close(), a.Close()); err != nil {
		t.Error(err)
	}
	if len(probed.args) != 0 {
		t.Errorf("it remembers devices that are gone: %v", probed.args)
	}
}

// Which drivers may have an arena follows from their source. One nobody has read is refused.
func TestArenaDrivers(t *testing.T) {
	for _, c := range []struct{ driver, want string }{
		{"net_ixgbe", ""},
		{"net_i40e", ""},
		{"net_igc", "beyond it"},
		{"net_iavf", "also when the card has not"},
		{"net_virtio_user", "without knowing"},
		{"net_virtio", "thread of its own"},
		{"net_memif", "thread of its own"},
		{"net_bnxt", "thread of its own"},
		{"net_bonding", "order"},
		{"mlx5_pci", ""},
		{"net_ring", "sender's"},
		{"net_new", "not been read"},
		{"", "not been read"},
	} {
		cfg := config{frameSize: 4096, mtu: 1500, rxQueues: 1, txQueues: 1, rxDepth: 1024, txDepth: 1024}
		di := eal.DevInfo{Driver: c.driver, MaxRxDesc: 4096, MaxTxDesc: 4096}
		if err := arenaFits(cfg, di); c.want == "" && err != nil {
			t.Errorf("%s may have an arena, and it does not fit: %v", c.driver, err)
		}
		if got := arenaRefused(c.driver); (got == "") != (c.want == "") || !strings.Contains(got, c.want) {
			t.Errorf("%s: %q, want %q", c.driver, got, c.want)
		}
	}
}

// A driver that may have an arena has to say what is needed to refuse what does not work with it.
func TestArenaDriversAreComplete(t *testing.T) {
	for name, d := range arenaDrivers {
		if (d.refused == "") != (d.unit > 0) {
			t.Errorf("%s: %+v", name, d)
		}
		if d.refused == "" && name != "net_null" && d.refill == 0 {
			t.Errorf("%s: a card, and when does it refill?", name)
		}
	}
}

// How many packets a driver is asked for at a time is in the table, and it is as long as ever for one that says nothing.
func TestArenaBurst(t *testing.T) {
	for driver, want := range map[string]int{"mlx5_pci": 16, "net_null": 0} {
		if b := (arenaUse{rx: 1, tx: 1}).booking(config{rxDepth: 1024, txDepth: 1024}, driver, 0, 0); b.Burst != want {
			t.Errorf("%s: %d, want %d", driver, b.Burst, want)
		}
	}
	for name, d := range arenaDrivers {
		if d.burst < 0 || d.burst > eal.PacketBurst || d.burst%8 != 0 {
			t.Errorf("%s: %d packets at a time", name, d.burst)
		}
	}
}

// What a card cannot do with the frames or the depths is found before it gets an arena. Later on it would cost the
// arena, which other devices use too.
func TestArenaFitsTheCard(t *testing.T) {
	ring := eal.DevInfo{MinRxDesc: 32, MaxRxDesc: 4096, RxDescAlign: 8, MinTxDesc: 32, MaxTxDesc: 4096, TxDescAlign: 8}
	for _, c := range []struct {
		driver           string
		frame, mtu       int
		rxDepth, txDepth int
		want             string
	}{
		{"net_ixgbe", 4096, 1500, 1024, 1024, ""},
		{"net_ixgbe", 4096, 1500, 4096, 4096, ""},
		{"net_ixgbe", 4096, 1500, 8192, 1024, "a receive queue of 8192, and net_ixgbe takes 32 to 4096 in steps of 8"},
		{"net_ixgbe", 4096, 1500, 1024, 8192, "a send queue of 8192"},
		{"net_ixgbe", 4096, 1500, 16, 1024, "a receive queue of 16"},
		{"net_ixgbe", 4096, 1500, 1024, 16, "a send queue of 16"},
		{"net_ixgbe", 4096, 1500, 1028, 1024, "a receive queue of 1028"},
		{"net_ixgbe", 4096, 1500, 1024, 1028, "a send queue of 1028"},
		// It counts in kilobytes, so of 1728 bytes it uses 1024.
		{"net_ixgbe", 2048, 1500, 1024, 1024, "WithFrameSize"},
		{"net_e1000_igb", 2048, 1500, 1024, 1024, "WithFrameSize"},
		{"net_e1000_igb", 2048, 1500, 1024, 1024, "WithFrameSize"},
		{"net_ixgbe", 2048, 994, 1024, 1024, ""},
		{"net_ixgbe", 2048, 995, 1024, 1024, "WithFrameSize"},
		{"net_i40e", 2048, 1500, 1024, 1024, ""},
		// It uses the buffer to the last byte: 1728 less the 30 of the headers.
		{"mlx5_pci", 2048, 1698, 1024, 1024, ""},
		{"mlx5_pci", 2048, 1699, 1024, 1024, "WithFrameSize"},
		{"mlx5_pci", 4096, 1500, 64, 1024, "fewer than 96"},
		{"mlx5_pci", 4096, 1500, 1024, 32, "fewer than 64"},
		{"mlx5_pci", 4096, 1500, 1024, 64, ""},
		// The driver takes these rings, and refills them only when more than 32 or 64 buffers are missing.
		{"net_e1000_igb", 4096, 1500, 32, 1024, "fewer than 64 net_e1000_igb may never refill"},
		{"net_e1000_igb", 4096, 1500, 64, 1024, ""},
		{"net_e1000_igb", 4096, 1500, 56, 1024, "fewer than 64"},
		{"net_ixgbe", 4096, 1500, 64, 1024, "fewer than 96"},
		{"net_i40e", 4096, 1500, 64, 1024, "fewer than 96"},
		{"net_ice", 4096, 1500, 64, 1024, "fewer than 96"},
		{"net_ice", 4096, 1500, 96, 1024, ""},
		{"net_null", 4096, 1500, 32, 1024, ""},
		{"net_i40e", 2048, 1634, 1024, 1024, ""},
		{"net_i40e", 2048, 1635, 1024, 1024, "WithFrameSize"},
	} {
		di := ring
		di.Driver = c.driver
		cfg := config{frameSize: c.frame, mtu: c.mtu, rxQueues: 1, txQueues: 1, rxDepth: c.rxDepth, txDepth: c.txDepth}
		if err := arenaFits(cfg, di); (err == nil) != (c.want == "") || err != nil && !strings.Contains(err.Error(), c.want) {
			t.Errorf("%+v: %v", c, err)
		}
	}

	a := anArena(t, 512)
	beside, err := onArenas("net_null72", use(a))
	if err != nil {
		t.Fatal(err)
	}
	if d, err := onArenas("net_null73", use(a), WithMTU(1700)); err == nil || !strings.Contains(err.Error(), "WithFrameSize") {
		d.Close()
		t.Errorf("an MTU that does not fit: %v", err)
	}
	if err := beside.Close(); err != nil {
		t.Errorf("the device beside it: %v", err)
	}
	whole(t, a)
}

// A driver that fills its receive ring when it starts takes the buffers out of the arena, no more than
// were booked, and gives all of them back.
func TestArenaVirtioFillsItsRing(t *testing.T) {
	if os.Getenv("PACKETIO_VETH_TESTS") != "1" {
		t.Skip("set PACKETIO_VETH_TESTS=1 to run: this makes a tap device")
	}
	if _, err := os.Stat("/dev/vhost-net"); err != nil {
		t.Skip("needs /dev/vhost-net")
	}
	// It may not have one, but it is the only driver here that has a ring.
	was := arenaDrivers["net_virtio_user"]
	arenaDrivers["net_virtio_user"] = arenaDriver{unit: 1}
	defer func() { arenaDrivers["net_virtio_user"] = was }()
	a := anArena(t, 1024)
	for range 5 {
		d, err := onArenas("net_virtio_user60,path=/dev/vhost-net,iface=pioarena0,queues=1,queue_size=64", use(a))
		if err != nil {
			t.Fatal(err)
		}
		if out := a.frames - a.mem.Level(); out < arenaDepth/2 || out > arenaDepth+driverAhead {
			t.Errorf("the driver has %d buffers in a ring of %d", out, arenaDepth)
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
	}
	whole(t, a)
}

// lazy is a card that sends at once, and frees what it has sent only when it is given another packet.
type lazy struct {
	a     *eal.Arena
	depth int
	ring  []uint64
}

func (c *lazy) Receive(int, []uint64) int { return 0 }
func (c *lazy) Send(_ int, mbufs []uint64) int {
	done := min(len(c.ring), 32)
	if done > 0 {
		c.a.Give(c.ring[:done])
	}
	n := min(len(mbufs), c.depth-len(c.ring)+done)
	c.ring = append(slices.Clone(c.ring[done:]), mbufs[:n]...)
	return n
}

// In the smallest arena that a device can have, sending never comes to an end, though the driver frees nothing
// between two sends: when the ring is full there is still a frame to send.
func TestArenaSmallestGoesOn(t *testing.T) {
	for _, c := range []struct{ depth, queues int }{{32, 1}, {64, 1}, {256, 1}, {256, 3}} {
		u, cfg := arenaUse{tx: c.queues}, config{txDepth: c.depth}
		var place *eal.Place
		port := eal.Port(fakeport.Driven(0, several{}))
		for frames := c.depth * c.queues; place == nil; frames++ {
			if u.arena != nil {
				whole(t, u.arena)
			}
			u.arena = anArena(t, frames)
			place, _ = u.arena.attach(port, u.booking(cfg, "net_null", 0, 0))
		}
		a := u.arena.mem
		cards := make([]*lazy, c.queues)
		for i := range cards {
			cards[i] = &lazy{a: a, depth: c.depth}
		}
		fakeport.Driven(0, several(cards))
		mine := make([]uint32, u.arena.frames)
		for turn := range 200 {
			n, f := a.Alloc(mine)
			if f != nil {
				t.Fatal(f)
			}
			if n == 0 {
				t.Errorf("%d queues of %d in %d frames: nothing is left to send after %d turns", c.queues, c.depth, u.arena.frames, turn)
				break
			}
			for _, f := range mine[:n] {
				a.Packets()[f].Length = 60
			}
			left := mine[:n]
			for _, q := range place.Tx {
				k, _, _, f := q.Send(left)
				if f != nil {
					t.Fatal(f)
				}
				left = left[k:]
			}
			if f := a.Release(left); f != nil {
				t.Fatal(f)
			}
		}
		h := eal.NewHold(port)
		h.Add(a, place)
		if f := h.Test(func() {
			for _, card := range cards {
				if len(card.ring) > 0 {
					a.Give(card.ring)
				}
			}
		}); f != nil {
			t.Fatal(f)
		}
		if err := u.arena.detach(port, place, u.booking(cfg, "net_null", 0, 0), nil); err != nil {
			t.Fatal(err)
		}
		whole(t, u.arena)
	}
}

// several is a card for each queue.
type several []*lazy

func (c several) Receive(int, []uint64) int          { return 0 }
func (c several) Send(queue int, mbufs []uint64) int { return c[queue].Send(0, mbufs) }

// The frames are the arenas'. How many a copying device could have does not count.
func TestArenaFramesAreNotShared(t *testing.T) {
	a := anArena(t, 64)
	defer whole(t, a)
	d, err := onArenas("net_null43", use(a), WithRxQueues(64), WithTxQueues(64), WithRxDepth(32768), WithTxDepth(32768))
	if err == nil {
		d.Close()
		t.Fatal("it opened")
	}
	if strings.Contains(err.Error(), "reserves") || !strings.Contains(err.Error(), "have an arena, and the device has 64") {
		t.Error(err)
	}
}

// Forwarding leaves no work for the garbage collector.
func TestArenaForwardsWithoutAllocating(t *testing.T) {
	a := anArena(t, 512)
	d, err := onArenas("net_null76", use(a))
	if err != nil {
		t.Fatal(err)
	}
	q, packets := d.arenas.places[0], make([]uint32, 2*eal.PacketBurst)
	if allocs := testing.AllocsPerRun(100, func() {
		n, _, f := q.Rx.Receive(packets)
		if f != nil || n != len(packets) {
			t.Fatalf("received %d, %v", n, f)
		}
		if n, _, _, f = q.Tx[0].Send(packets); f != nil || n != len(packets) {
			t.Fatalf("sent %d, %v", n, f)
		}
	}); allocs != 0 {
		t.Errorf("%v allocations", allocs)
	}
	if err := d.Close(); err != nil {
		t.Error(err)
	}
	whole(t, a)
}

// A packet through a device that costs next to nothing, received and sent in place.
func BenchmarkArenaForward(b *testing.B) {
	if os.Geteuid() != 0 {
		b.Skip("needs root")
	}
	if err := eal.Init(eal.Args{NoHuge: true, Memory: 256}); err != nil {
		b.Skip(err)
	}
	a, err := newArena(4096, 2048, -1)
	if err != nil {
		b.Skip(err)
	}
	d, err := onArenas("net_null68", use(a))
	if err != nil {
		b.Fatal(err)
	}
	defer func() { d.Close(); a.close() }()
	q := d.arenas.places[0]
	packets := make([]uint32, 256)
	for _, batch := range []int{32, 64, 256} {
		b.Run(fmt.Sprint(batch), func(b *testing.B) {
			for i := 0; i < b.N; i += batch {
				n, _, f := q.Rx.Receive(packets[:batch])
				if f != nil || n != batch {
					b.Fatal(n, f)
				}
				if n, _, _, f = q.Tx[0].Send(packets[:n]); f != nil || n != batch {
					b.Fatal(n, f)
				}
			}
		})
	}
}
