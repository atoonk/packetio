//go:build linux && cgo && dpdk && amd64

package eal

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

// i40e and ice say that they have stopped also when one of their queues did not. No driver without a card tells the
// state of its queues, so this has one of its own.
func TestStopLooksAtTheQueues(t *testing.T) {
	cannot := t.Skipf
	if os.Getenv("PACKETIO_CONFORM_REQUIRED") != "" {
		cannot = t.Fatalf
	}
	cc := os.Getenv("CC")
	if cc == "" {
		cc = "cc"
	}
	bin := filepath.Join(t.TempDir(), "stop")
	if out, err := exec.Command(cc, "-O2", "-I/usr/include/dpdk", "-I/usr/include/x86_64-linux-gnu/dpdk", "-o", bin, "testdata/stop.c",
		"-lrte_eal", "-lrte_log", "-lrte_ethdev", "-lrte_mempool", "-lrte_mbuf", "-lrte_ring", "-lpthread").CombinedOutput(); err != nil {
		cannot("it does not build here: %v\n%s", err, out)
	}
	if out, err := exec.Command(bin).CombinedOutput(); err != nil {
		t.Errorf("%v\n%s", err, out)
	}
}
