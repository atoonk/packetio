//go:build linux && cgo && dpdk && (amd64 || arm64)

package dpdk_test

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/atoonk/packetio/dpdk"
)

func openFiles(t *testing.T) int {
	t.Helper()
	e, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Skip(err)
	}
	return len(e)
}

// needNull skips where the tests run on a device of the user's: these open
// several of their own.
func needNull(t *testing.T) {
	t.Helper()
	if name, _ := device(); name != "net_null0" {
		t.Skipf("only on net_null, not %s", name)
	}
	if spread, reason := maySpread(t); !spread {
		t.Skipf("this device keeps the plain layout: %s", reason)
	}
}

// Opening and closing for a long time, with every step of Open failing in turn,
// for one layout or for both, and with frames still out at Close: the layout is
// always the one it should be, and nothing piles up until an Open fails.
func TestFallbackManyTimes(t *testing.T) {
	needNull(t)
	opts := []dpdk.Option{dpdk.WithoutHugePages(256), dpdk.WithTxQueues(2), dpdk.WithRxQueues(2),
		dpdk.WithFrames(1027), dpdk.WithTxDepth(128), dpdk.WithRxDepth(128)}
	var steps []string
	dpdk.FailAt(t, func(step string, _ int) error { steps = append(steps, step); return nil })
	d, err := dpdk.Open("net_null0", opts...)
	if err != nil {
		t.Fatal(err)
	}
	d.Close()
	if len(steps) != 1+4+4 {
		t.Fatalf("Open went through %v, want a reservation, 4 pools and 4 queues", steps)
	}
	const normal, fallback, refused, modes = 0, 1, 2, 3
	files := 0
	for i := 0; i < 8*modes*len(steps); i++ {
		if i == len(steps) {
			files = openFiles(t)
		}
		step, mode := steps[i%len(steps)], i/len(steps)%modes
		dpdk.FailAt(t, func(s string, stride int) error {
			if s == step && (mode == refused || mode == fallback && stride%128 == 64) {
				return errors.New("made to fail")
			}
			return nil
		})
		d, err := dpdk.Open("net_null0", opts...)
		if mode == refused {
			if err == nil {
				t.Fatalf("round %d opened with %s refused", i, step)
			}
			continue
		}
		if err != nil {
			t.Fatalf("round %d, %s: %v", i, step, err)
		}
		if spread := d.Info().Stride == 2112; spread != (mode == normal) {
			t.Fatalf("round %d, %s: Stride %d", i, step, d.Info().Stride)
		}
		exercise(t, d)
		if i%2 == 1 { // some frames are out when it closes
			d.TxQueue(0).SendFunc(32, func(int, []byte) int { return 64 })
			d.RxQueue(0).Fill(64)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("round %d: close: %v", i, err)
		}
	}
	if n := openFiles(t); n > files {
		t.Errorf("%d files open, %d at the start", n, files)
	}
}

// Ports with different distances work next to each other, all busy at once, and
// close in any order.
func TestDifferentDistancesInOneProcess(t *testing.T) {
	needNull(t)
	for round := 0; round < 3; round++ {
		var devs []*dpdk.Device
		for i, c := range []struct {
			size, stride int
			opts         []dpdk.Option
		}{
			{2048, 2112, nil}, {2048, 2048, []dpdk.Option{dpdk.WithPowerOfTwoFrames()}},
			{4096, 4160, nil}, {4096, 4096, []dpdk.Option{dpdk.WithPowerOfTwoFrames()}},
		} {
			d, err := dpdk.Open(fmt.Sprintf("net_null%d", i), append(c.opts, dpdk.WithoutHugePages(256),
				dpdk.WithTxQueues(2), dpdk.WithRxQueues(2), dpdk.WithFrames(1027), dpdk.WithFrameSize(c.size),
				dpdk.WithTxDepth(128), dpdk.WithRxDepth(128), dpdk.WithoutAffinity())...)
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close()
			if d.Info().Stride != c.stride || d.Region().FrameSize() != c.stride {
				t.Fatalf("port %d: Stride %d and FrameSize %d, want %d", i, d.Info().Stride, d.Region().FrameSize(), c.stride)
			}
			devs = append(devs, d)
		}
		done := make(chan error, len(devs))
		for _, d := range devs {
			go func() { done <- busy(d) }()
		}
		for range devs {
			if err := <-done; err != nil {
				t.Error(err)
			}
		}
		for _, i := range []int{2, 0, 3, 1} {
			if err := devs[i].Close(); err != nil {
				t.Error(err)
			}
		}
	}
}

// Where memory is short because other devices took the wider distance, the error
// says what to do. Without such a device it does not blame them.
func TestNoMemoryBesideSpreadDevices(t *testing.T) {
	needNull(t)
	openNull := func(i int) (*dpdk.Device, error) {
		return dpdk.Open(fmt.Sprintf("net_null%d", i), dpdk.WithoutHugePages(256), dpdk.WithFrames(1027),
			dpdk.WithTxDepth(128), dpdk.WithRxDepth(128), dpdk.WithoutAffinity())
	}
	short := func(on bool) {
		dpdk.FailAt(t, func(step string, _ int) error {
			if on && step == "reserve" {
				return errors.New("no memory")
			}
			return nil
		})
	}
	fails := func(when string, hint bool) {
		t.Helper()
		short(true)
		defer short(false)
		_, err := openNull(1)
		if err == nil || !strings.Contains(err.Error(), "no memory") || strings.Contains(err.Error(), "WithPowerOfTwoFrames") != hint {
			t.Errorf("%s: %v", when, err)
		}
	}
	fails("alone", false)
	d, err := openNull(0)
	if err != nil {
		t.Fatal(err)
	}
	fails("beside a spread device", true)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	fails("after it has closed", false)
}

// A link that goes down takes nothing with it: SendFunc goes on returning, no
// frame is lost, and the port closes and opens again.
func TestLinkDownLosesNoFrame(t *testing.T) {
	name, peer := vethPair(t)
	for round := 0; round < 3; round++ {
		d, err := dpdk.Open(fmt.Sprintf("net_af_packet7,iface=%s", name), dpdk.WithoutHugePages(256),
			dpdk.WithTxQueues(1), dpdk.WithRxQueues(1), dpdk.WithFrames(1027), dpdk.WithFrameSize(4096), dpdk.WithTxDepth(256), dpdk.WithRxDepth(256))
		if err != nil {
			t.Fatal(err)
		}
		q := d.TxQueue(0)
		free := q.NumFreeFrames()
		if out, err := exec.Command("ip", "link", "set", peer, "down").CombinedOutput(); err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		for i := 0; i < 200; i++ {
			if _, err := q.SendFunc(32, func(int, []byte) int { return 100 }); err != nil {
				t.Fatalf("link down: %v", err)
			}
			if n := q.NumFreeFrames() + q.NumInFlight(); n != free {
				t.Fatalf("%d frames left of %d", n, free)
			}
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		if out, err := exec.Command("ip", "link", "set", peer, "up").CombinedOutput(); err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		for i := 0; i < 200; i++ {
			if b, _ := os.ReadFile("/sys/class/net/" + name + "/carrier"); strings.TrimSpace(string(b)) == "1" {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}
