//go:build linux && cgo && dpdk && (amd64 || arm64)

package dpdk_test

import (
	"errors"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk"
)

// Link reads an open port's carrier without error, and says ErrClosed once the
// device is closed. Whether it follows a cable pulled out is the driver's to
// answer and needs a real NIC: the af_packet driver reports its link as always
// up, whatever the netdev under it does.
func TestLinkReadsUntilClosed(t *testing.T) {
	needRoot(t)
	if os.Getenv("PACKETIO_VETH_TESTS") == "" {
		t.Skip("set PACKETIO_VETH_TESTS=1 to allow this test to create veth interfaces")
	}
	if os.Getenv("PACKETIO_DPDK_DEV") != "" || os.Getenv("PACKETIO_IFACE") != "" {
		t.Skip("this test opens its own device, and the environment is pinned to another")
	}
	name := "piol" + strconv.Itoa(os.Getpid()%1000)
	peer := name + "p"
	if out, err := exec.Command("ip", "link", "add", name, "type", "veth",
		"peer", "name", peer).CombinedOutput(); err != nil {
		t.Skipf("cannot create a veth pair: %v: %s", err, out)
	}
	t.Cleanup(func() { exec.Command("ip", "link", "del", name).Run() })
	ip := func(dev, state string) {
		t.Helper()
		if out, err := exec.Command("ip", "link", "set", dev, state).CombinedOutput(); err != nil {
			t.Fatalf("ip link set %s %s: %v: %s", dev, state, err, out)
		}
	}
	ip(name, "up")
	ip(peer, "up")

	d, err := dpdk.Open("net_af_packet7,iface="+name,
		dpdk.WithoutHugePages(256), dpdk.WithTxQueues(1), dpdk.WithRxQueues(1),
		dpdk.WithFrameSize(4096), dpdk.WithFrames(1024),
		dpdk.WithTxDepth(256), dpdk.WithRxDepth(256))
	if err != nil {
		t.Skipf("cannot open the af_packet driver on %s: %v", name, err)
	}
	closed := false
	defer func() {
		if !closed {
			d.Close()
		}
	}()

	// The af_packet driver is reached through the veth it was opened on, and
	// says so: that netdev's carrier is the one that means anything here.
	if out, err := exec.Command("cat", "/sys/class/net/"+name+"/ifindex").Output(); err == nil {
		want, _ := strconv.Atoi(strings.TrimSpace(string(out)))
		if got := d.Info().KernelIfIndex; got != want {
			t.Fatalf("KernelIfIndex = %d, want %s's ifindex %d", got, name, want)
		}
	}

	for i := 0; i < 3; i++ {
		up, _, err := d.Link()
		if err != nil {
			t.Fatalf("Link on an open device: %v", err)
		}
		if !up {
			t.Fatalf("Link reads down on an af_packet port, which reports always up")
		}
	}

	d.Close()
	closed = true
	if _, _, err := d.Link(); !errors.Is(err, packetio.ErrClosed) {
		t.Fatalf("Link on a closed device: %v, want ErrClosed", err)
	}
}
