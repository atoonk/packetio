//go:build linux

package afpacket_test

import (
	"net"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/afpacket"
	"github.com/atoonk/packetio/internal/conform"
)

// TestConformance runs the shared backend suite against afpacket, on a veth
// pair so it needs no hardware. Without root it skips, like the other veth
// tests.
func TestConformance(t *testing.T) {
	conform.Run(t, func(t *testing.T) packetio.Device { return openLoop(t) })
}

// The suite skips what needs packets where none arrive, so whether they do is looked at here.
func TestLoop(t *testing.T) {
	d := openLoop(t)
	if d == nil {
		t.Skip("cannot open a device here")
	}
	defer d.Close()
	tx, rx := d.TxQueue(0), d.RxQueue(0)
	rx.Fill(rx.NumFreeFillSlots())
	packet := make([]byte, 60)
	packet[0], packet[12], packet[13] = 2, 0x88, 0xb5
	for range 100 {
		tx.SendFunc(1, func(_ int, b []byte) int { return copy(b, packet) })
		rx.Poll(10 * time.Millisecond)
		if len(rx.Receive(1)) == 1 {
			return
		}
	}
	t.Error("the far end returns nothing")
}

// openLoop is a device that receives what it sends: the far end of its pair sends every packet
// back.
func openLoop(t *testing.T, opts ...afpacket.Option) packetio.Device {
	d, peer := openOnVethPeer(t, opts...)
	if d == nil {
		return nil
	}
	far, err := afpacket.Open(peer, afpacket.WithTxQueues(1), afpacket.WithRxQueues(1))
	if err != nil {
		d.Close()
		t.Fatalf("open the far end: %v", err)
	}
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		rx, tx := far.RxQueue(0), far.TxQueue(0)
		for {
			select {
			case <-stop:
				return
			default:
			}
			rx.Fill(rx.NumFreeFillSlots())
			rx.Poll(10 * time.Millisecond)
			got := rx.Receive(64)
			tx.SendFunc(len(got), func(i int, b []byte) int { return copy(b, rx.Region().Frame(got[i])) })
			rx.Recycle(got)
		}
	}()
	t.Cleanup(func() { close(stop); <-done; far.Close() })
	return d
}

// TestConformanceTimestamps runs the timestamp suite against the same veth
// device, sending its own traffic through the device's transmit queue: the
// pair carries nothing else, so anything that arrives is what was sent.
func TestConformanceTimestamps(t *testing.T) {
	var peer string
	open := func(t *testing.T) packetio.Device {
		d, p := openOnVethPeer(t)
		peer = p
		return d
	}
	conform.RunTimestamps(t, open, func(t *testing.T, _ conform.Device) int {
		return sendEight(t, peer)
	})
}

// sendEight sends eight small frames from the far end of the pair and returns
// how many the kernel took.
func sendEight(t *testing.T, peer string) int {
	s, err := afpacket.Open(peer, afpacket.WithTxQueues(1), afpacket.WithRxQueues(0))
	if err != nil {
		t.Logf("cannot open a sender on %s: %v", peer, err)
		return 0
	}
	defer s.Close()
	n, err := s.TxQueue(0).SendFunc(8, func(i int, buf []byte) int {
		return copy(buf, []byte{
			0x02, 0, 0, 0, 0, 2, 0x02, 0, 0, 0, 0, 1, 0x08, 0x00,
			byte(i), 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
			0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
			0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
		})
	})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	return n
}

// The same two suites over the slot ring WithLowLatency selects. The contract
// is the backend's, not the ring's, so every line of it has to hold for both.
func TestConformanceLowLatency(t *testing.T) {
	conform.Run(t, func(t *testing.T) packetio.Device { return openLoop(t, afpacket.WithLowLatency()) })
}

func TestConformanceTimestampsLowLatency(t *testing.T) {
	var peer string
	open := func(t *testing.T) packetio.Device {
		d, p := openOnVethPeer(t, afpacket.WithLowLatency())
		peer = p
		return d
	}
	conform.RunTimestamps(t, open, func(t *testing.T, _ conform.Device) int {
		return sendEight(t, peer)
	})
}

// What one end of the pair sends arrives at the other as it was, on both rings.
func TestConformanceCopies(t *testing.T) {
	for name, opts := range map[string][]afpacket.Option{"blocks": nil, "slots": {afpacket.WithLowLatency()}} {
		t.Run(name, func(t *testing.T) {
			conform.RunCopies(t, func(t *testing.T) (packetio.Device, packetio.Device) {
				a, peer := openOnVethPeer(t, opts...)
				if a == nil {
					return nil, nil
				}
				b, err := afpacket.Open(peer, append([]afpacket.Option{afpacket.WithTxQueues(1),
					afpacket.WithRxQueues(1), afpacket.WithFrames(256)}, opts...)...)
				if err != nil {
					a.Close()
					t.Logf("open: %v", err)
					return nil, nil
				}
				return a, b
			})
		})
	}
}

// openOnVethPeer opens a device on one end of a new veth pair, and names the other.
func openOnVethPeer(t *testing.T, extra ...afpacket.Option) (packetio.Device, string) {
	{
		if os.Geteuid() != 0 {
			t.Log("needs root to create a veth pair and open AF_PACKET sockets")
			return nil, ""
		}
		// Opt-in, for the reason in veth_test.go: this creates and destroys
		// interfaces on the machine it runs on.
		if os.Getenv("PACKETIO_VETH_TESTS") == "" {
			t.Log("set PACKETIO_VETH_TESTS=1 to allow this test to create veth interfaces")
			return nil, ""
		}
		name := "pioc" + strconv.Itoa(os.Getpid()%1000)
		if _, err := net.InterfaceByName(name); err == nil {
			t.Logf("an interface called %s already exists; not touching it", name)
			return nil, ""
		}
		if out, err := exec.Command("ip", "link", "add", name, "type", "veth",
			"peer", "name", name+"p").CombinedOutput(); err != nil {
			t.Logf("cannot create a veth pair: %v: %s", err, out)
			return nil, ""
		}
		t.Cleanup(func() { exec.Command("ip", "link", "del", name).Run() })
		for _, n := range []string{name, name + "p"} {
			exec.Command("sysctl", "-qw", "net.ipv6.conf."+n+".disable_ipv6=1").Run()
			exec.Command("ip", "link", "set", n, "up").Run()
		}
		d, err := afpacket.Open(name, append([]afpacket.Option{afpacket.WithTxQueues(1),
			afpacket.WithRxQueues(1), afpacket.WithFrames(256)}, extra...)...)
		if err != nil {
			t.Logf("open: %v", err)
			return nil, ""
		}
		return d, name + "p"
	}
}
