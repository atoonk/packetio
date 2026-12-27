//go:build linux && cgo && dpdk && (amd64 || arm64)

package dpdk

import (
	"strings"
	"testing"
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
	} {
		for name, open := range map[string]func() (*Device, error){
			"name":        func() (*Device, error) { return Open("net_null_refused," + bad) },
			"WithDevArgs": func() (*Device, error) { return Open("net_null_refused", WithDevArgs(bad)) },
		} {
			if _, err := open(); err == nil || !strings.Contains(err.Error(), "other memory") {
				t.Errorf("%s in %s: %v, want it refused", bad, name, err)
			}
		}
	}
	for _, good := range []string{
		"", "0000:c1:00.1", "mprq_en=0", "mprq_en=0x0", "mprq_log_stride_num=4", "ext-buffer=0,iface=/tmp/mprq_en",
	} {
		if err := inOtherMemory(good); err != nil {
			t.Errorf("%s: %v, want it accepted", good, err)
		}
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
		if _, err := Open(bad); err == nil || !strings.Contains(err.Error(), "net_ring") ||
			!strings.Contains(err.Error(), "not supported") {
			t.Errorf("%s: %v, want it refused", bad, err)
		}
	}
	if _, err := Open("net_failsafe0", WithDevArgs("dev(net_ring0)")); err == nil || !strings.Contains(err.Error(), "not supported") {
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
