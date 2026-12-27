//go:build linux && cgo && dpdk && (amd64 || arm64)

package eal

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// TestTheRingsWithThreadSanitizer runs the C side of the two rings in a program of their
// own, testdata/rings.c. Go's race detector does not see C, and x86 hides what is missing.
// The same program with acquire or release taken away has to be caught, or it proves nothing.
func TestTheRingsWithThreadSanitizer(t *testing.T) {
	cannot := t.Skipf
	if os.Getenv("PACKETIO_CONFORM_REQUIRED") != "" {
		cannot = t.Fatalf
	}
	cc := os.Getenv("CC")
	if cc == "" {
		cc = "cc"
	}
	triplet := map[string]string{"amd64": "x86_64", "arm64": "aarch64"}[runtime.GOARCH] + "-linux-gnu"
	build := func(name string, flags ...string) string {
		bin := filepath.Join(t.TempDir(), name)
		// Without fortify, because ThreadSanitizer does not see its memcpy.
		args := append(flags, "-U_FORTIFY_SOURCE", "-O2", "-g", "-fsanitize=thread", "-I/usr/include/dpdk", "-I/usr/include/"+triplet+"/dpdk",
			"-o", bin, "testdata/rings.c", "-lrte_eal", "-lrte_log", "-lrte_ethdev", "-lrte_mempool", "-lrte_mbuf", "-lrte_ring", "-lpthread")
		if out, err := exec.Command(cc, args...).CombinedOutput(); err != nil {
			cannot("no program with ThreadSanitizer: %v\n%s", err, out)
		}
		return bin
	}
	run := func(bin, ring string) (string, error) {
		// ThreadSanitizer cannot work with as much randomness in addresses as some
		// kernels have, and says so before the program starts.
		cmd := exec.Command("setarch", "-R", bin, ring)
		cmd.Env = append(os.Environ(), "TSAN_OPTIONS=exitcode=66")
		out, err := cmd.CombinedOutput()
		if strings.Contains(string(out), "unexpected memory mapping") || strings.HasPrefix(string(out), "setarch:") {
			cannot("%s", out)
		}
		return string(out), err
	}
	good := build("rings")
	noAcquire := build("acquire", "-U__ATOMIC_ACQUIRE", "-D__ATOMIC_ACQUIRE=__ATOMIC_RELAXED")
	noRelease := build("release", "-U__ATOMIC_RELEASE", "-D__ATOMIC_RELEASE=__ATOMIC_RELAXED")
	for _, ring := range []string{"supply", "returned"} {
		if out, err := run(good, ring); err != nil || !strings.Contains(out, "went through") {
			t.Errorf("%s: %v\n%s", ring, err, out[:min(len(out), 4000)])
		}
		for how, bin := range map[string]string{"acquire": noAcquire, "release": noRelease} {
			if out, err := run(bin, ring); err == nil || !strings.Contains(out, "data race") {
				t.Errorf("%s: nothing was found without %s: %v\n%s", ring, how, err, out[:min(len(out), 1000)])
			}
		}
	}
}
