//go:build linux && cgo && dpdk && (amd64 || arm64)

package dpdk

import (
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/atoonk/packetio"
)

// A PCI address is joined into a /sys path, so anything that is not one has to
// be refused before it gets there.
func TestSafePCIAddr(t *testing.T) {
	for _, ok := range []string{"0000:c1:00.1", "c1:00.1", "0000:01:00.0", "ffff:ff:1f.7"} {
		if !safePCIAddr(ok) {
			t.Errorf("%q refused, want accepted", ok)
		}
	}
	for _, bad := range []string{
		"", "../../etc/passwd:x.y", "0000:c1:00.1/../..", "0000:c1:00.8",
		"zzzz:c1:00.1", "0000:c1:00", "0000:c1:00.1\x00",
	} {
		if safePCIAddr(bad) {
			t.Errorf("%q accepted, want refused", bad)
		}
	}
}

// A driver told to attach other memory to the mbufs it delivers cannot be used: refused
// when it is opened, whether the argument is in the name or in WithDevArgs.
func TestOtherMemoryIsRefusedAtOpen(t *testing.T) {
	for _, bad := range []string{
		"mprq_en=1", "rx_vec_en=0,mprq_en=1", "mprq_en=0x1,rx_vec_en=0", "rx_extmbuf_enable=1",
		"iface=/tmp/s,ext-buffer=1", "mprq_en=0,mprq_en=1",
		"dev(0000:c1:00.0,mprq_en=1)", "dev(0000:c1:00.0,mprq_en=1),mac=02:00:00:00:00:01",
	} {
		for name, open := range map[string]func() (*Device, error){
			"name":        func() (*Device, error) { return Open("net_null_refused," + bad) },
			"WithDevArgs": func() (*Device, error) { return Open("net_null_refused", WithDevArgs(bad)) },
		} {
			if _, err := open(); !errors.Is(err, packetio.ErrUnsupported) || !strings.Contains(err.Error(), "leave it out or set it to 0") {
				t.Errorf("%s in %s: %v, want it refused", bad, name, err)
			}
		}
	}
	for _, good := range []string{
		"", "0000:c1:00.1", "mprq_en=0", "mprq_en=0x0", "mprq_log_stride_num=4", "ext-buffer=0,iface=/tmp/mprq_en",
		"net_memif0,role=server,socket=x/mprq_en=1/m.sock,id=1", "net_vhost0,iface=/tmp/a(ext-buffer=1)",
		"net_failsafe0,dev(0000:c1:00.0,mprq_en=0)",
	} {
		if err := inOtherMemory(good); err != nil {
			t.Errorf("%s: %v, want it accepted", good, err)
		}
	}
}

// mlx5 chooses its receive function itself. Only for a ring that is too short for its vector
// receive does Open tell it to leave that one out, and never against the caller's word. The
// argument is for that driver alone: others refuse to open with one they do not know, among
// them mlx4, which drives older cards of the same maker.
func TestVectorReceiveArgument(t *testing.T) {
	for _, c := range []struct {
		devargs, driver string
		rxDepth         int
		want            string
	}{
		{"0000:c1:00.1", "mlx5_core", 1024, "0000:c1:00.1"},
		{"0000:c1:00.1", "mlx5_core", 32, "0000:c1:00.1"},
		{"0000:c1:00.1", "mlx5_core", 16, "0000:c1:00.1,rx_vec_en=0"},
		{"0000:c1:00.1", "mlx5_core", 8, "0000:c1:00.1,rx_vec_en=0"},
		{"0000:c1:00.1", "mlx5_core", 1, "0000:c1:00.1,rx_vec_en=0"},
		{"0000:c1:00.1,dv_flow_en=1", "mlx5_core", 4, "0000:c1:00.1,dv_flow_en=1,rx_vec_en=0"},
		{"0000:c1:00.1,rx_vec_en=1", "mlx5_core", 4, "0000:c1:00.1,rx_vec_en=1"},
		{"0000:c1:00.1,rx_vec_en=0", "mlx5_core", 1024, "0000:c1:00.1,rx_vec_en=0"},
		{"0000:c1:00.1", "mlx4_core", 4, "0000:c1:00.1"},
		{"0000:c1:00.1", "vfio-pci", 4, "0000:c1:00.1"},
		{"net_null0", "", 4, "net_null0"},
	} {
		if got := withoutShortVector(c.devargs, c.driver, c.rxDepth); got != c.want {
			t.Errorf("%s on %s with a ring of %d: %s, want %s", c.devargs, c.driver, c.rxDepth, got, c.want)
		}
	}
}

func TestSysfsAddr(t *testing.T) {
	for in, want := range map[string]string{
		"0000:c1:00.1": "0000:c1:00.1", "C1:00.1": "0000:c1:00.1", "0001:0A:00.0": "0001:0a:00.0",
	} {
		if got := sysfsAddr(in); got != want {
			t.Errorf("%s: %s, want %s", in, got, want)
		}
	}
}

// Bonding is refused in the modes that rearrange a batch, under each of its names, also
// inside another device.
func TestBondingThatRearrangesIsRefusedAtOpen(t *testing.T) {
	for _, mode := range []string{"0", "2", "4", "6", "04", "x", ""} {
		for _, bad := range []string{
			"net_bonding0,mode=" + mode + ",slave=net_null0", "net_bonding0,member=net_null0,mode=" + mode,
			"net_failsafe0,dev(net_bonding0,mode=" + mode + ")", "net_failsafe0,dev(eth_bond0,mode=" + mode + ")",
		} {
			if _, err := Open(bad); !errors.Is(err, packetio.ErrUnsupported) || !strings.Contains(err.Error(), "middle of a batch") {
				t.Errorf("%s: %v, want it refused", bad, err)
			}
		}
	}
	if _, err := Open("net_bonding0", WithDevArgs("mode=4")); !errors.Is(err, packetio.ErrUnsupported) || !strings.Contains(err.Error(), "middle of a batch") {
		t.Errorf("in WithDevArgs: %v, want it refused", err)
	}
	for _, good := range []string{
		"net_bonding0,mode=1,slave=net_null0", "net_bonding0,mode=3", "net_bonding0,mode=5", "0000:c1:00.1",
		"net_memif0,socket=/run/net_bonding0,mode=4", "net_bonding0,mode=1,xmit_policy=l2/mode=4",
	} {
		if err := outOfOrder(good); err != nil {
			t.Errorf("%s: %v, want it accepted", good, err)
		}
	}
}

func TestNetvscDoesNotCopySmallPackets(t *testing.T) {
	const id = "7eb2b8a5-0b1e-4a6c-9d5f-00155d123456"
	for in, want := range map[string]string{
		"net_failsafe0,dev(" + id + ")":                                   "net_failsafe0,dev(" + id + ",tx_copybreak=0)",
		"net_failsafe0,dev(vmbus:" + id + ",tx_copybreak=256),dev(net_x)": "net_failsafe0,dev(vmbus:" + id + ",tx_copybreak=256,tx_copybreak=0),dev(net_x)",
		"net_failsafe0,dev(0000:c1:00.1)":                                 "net_failsafe0,dev(0000:c1:00.1)",
		"net_memif0,socket=/tmp/dev(" + id + ")":                          "net_memif0,socket=/tmp/dev(" + id + ")",
		"net_memif0,socket=/tmp/a,dev(" + id + ")":                        "net_memif0,socket=/tmp/a,dev(" + id + ")",
		"net_failsafe0,dev(net_memif0,socket=/tmp/dev(" + id + "))":       "net_failsafe0,dev(net_memif0,socket=/tmp/dev(" + id + "))",
		"net_tap0,iface=" + id:                                            "net_tap0,iface=" + id,
	} {
		if got := withoutCopybreak(in); got != want {
			t.Errorf("%s became %s, want %s", in, got, want)
		}
	}
}

// The driver refuses the last argument, and the error says with what Open went to it.
func TestOpenTellsNetvscNotToCopy(t *testing.T) {
	if os.Getenv("PACKETIO_DPDK_DEV") != "" {
		t.Skip("only without a device")
	}
	if d, err := Open("net_null_first", WithoutHugePages(256)); err != nil {
		t.Skip(err)
	} else {
		defer d.Close()
	}
	const id = "7eb2b8a5-0b1e-4a6c-9d5f-00155d123456"
	d, err := Open("net_failsafe_copy,dev("+id+"),mac=none", WithoutHugePages(256))
	if err == nil {
		d.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "dev("+id+",tx_copybreak=0)") {
		t.Errorf("%v, want it opened with tx_copybreak=0", err)
	}
}

// net_ring delivers the buffers of whoever sent, so a queue would only see packets that
// are not in its own frames. Refused under each of its names, also inside another device.
func TestNetRingIsRefusedAtOpen(t *testing.T) {
	for _, bad := range []string{
		"net_ring0", "net_ring", "net_ring0,nodeaction=x:0:CREATE",
		"net_bonding0,mode=1,slave=net_ring0", "net_bonding0,mode=1,member=eth_ring1",
		"net_failsafe0,dev(net_ring0)", "net_failsafe0,mac=02:00:00:00:00:01,dev(vdev:eth_ring0,x=1)",
	} {
		if _, err := Open(bad); !errors.Is(err, packetio.ErrUnsupported) || !strings.Contains(err.Error(), "net_ring") {
			t.Errorf("%s: %v, want it refused", bad, err)
		}
	}
	if _, err := Open("net_failsafe0", WithDevArgs("dev(net_ring0)")); !errors.Is(err, packetio.ErrUnsupported) {
		t.Errorf("in WithDevArgs: %v, want it refused", err)
	}
	for _, good := range []string{
		"net_null0", "0000:c1:00.1", "net_memif0,socket=/run/net_ring0", "net_vhost0,iface=/tmp/vdev/eth_ring", "net_pcap0,rx_pcap=net_ring.pcap",
		"net_memif0,socket=/tmp/test:net_ring0", "net_memif0,socket=/tmp/a(net_ring0)", "net_memif0,socket=/tmp/slave=net_ring0",
	} {
		if err := inOtherMemory(good); err != nil {
			t.Errorf("%s: %v, want it accepted", good, err)
		}
	}
}
