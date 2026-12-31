//go:build linux && cgo && dpdk && (amd64 || arm64)

package eal

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// TestTheRingsWithThreadSanitizer runs the C side of the two rings, and pio_tx_copy on top,
// in a program of their own, testdata/rings.c. Go's race detector does not see C, and x86 hides what is missing.
// testdata/arena.c does the same for an arena.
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
	build := func(source, name string, flags ...string) string {
		bin := filepath.Join(t.TempDir(), name)
		// Without fortify, because ThreadSanitizer does not see its memcpy.
		args := append(flags, "-U_FORTIFY_SOURCE", "-O2", "-g", "-fsanitize=thread", "-I/usr/include/dpdk", "-I/usr/include/"+triplet+"/dpdk",
			"-o", bin, source, "-lrte_eal", "-lrte_log", "-lrte_ethdev", "-lrte_mempool", "-lrte_mbuf", "-lrte_ring", "-lpthread")
		if out, err := exec.Command(cc, args...).CombinedOutput(); err != nil {
			cannot("no program with ThreadSanitizer: %v\n%s", err, out)
		}
		return bin
	}
	run := func(bin, ring string) (string, error) {
		// ThreadSanitizer cannot work with as much randomness in addresses as some
		// kernels have, and says so before the program starts.
		cmd := exec.Command("setarch", "-R", bin, ring)
		// One race is enough. After many of them the program sometimes hangs.
		cmd.Env = append(os.Environ(), "TSAN_OPTIONS=exitcode=66:halt_on_error=1")
		out, err := cmd.CombinedOutput()
		if strings.Contains(string(out), "unexpected memory mapping") || strings.HasPrefix(string(out), "setarch:") {
			cannot("%s", out)
		}
		return string(out), err
	}
	for source, parts := range map[string][]string{"testdata/rings.c": {"supply", "returned", "copy"}, "testdata/arena.c": {"turns", "faults", "workers"}} {
		good := build(source, "good")
		noAcquire := build(source, "acquire", "-U__ATOMIC_ACQUIRE", "-D__ATOMIC_ACQUIRE=__ATOMIC_RELAXED")
		noRelease := build(source, "release", "-U__ATOMIC_RELEASE", "-D__ATOMIC_RELEASE=__ATOMIC_RELAXED")
		for _, part := range parts {
			if out, err := run(good, part); err != nil || !strings.Contains(out, "went through") {
				t.Errorf("%s: %v\n%s", part, err, out[:min(len(out), 4000)])
			}
			if part == "faults" || part == "workers" {
				continue // a fault is one number and orders nothing else, and the workers share nothing
			}
			for how, bin := range map[string]string{"acquire": noAcquire, "release": noRelease} {
				// On a busy machine the threads may hardly meet, so it gets a minute.
				out, err := run(bin, part)
				for stop := time.Now().Add(time.Minute); err == nil && time.Now().Before(stop); {
					out, err = run(bin, part)
				}
				if err == nil || !strings.Contains(out, "data race") {
					t.Errorf("%s: nothing was found without %s: %v\n%s", part, how, err, out[:min(len(out), 1000)])
				}
			}
		}
	}
}

// TestAddressesWithSanitizer gives C addresses that name nothing. Both compilers know of
// sums of pointers that the other lets pass, so each that is there gets its turn.
func TestAddressesWithSanitizer(t *testing.T) {
	triplet := map[string]string{"amd64": "x86_64", "arm64": "aarch64"}[runtime.GOARCH] + "-linux-gnu"
	ran := false
	for _, cc := range []string{"gcc", "clang"} {
		if _, err := exec.LookPath(cc); err != nil {
			continue
		}
		bin := filepath.Join(t.TempDir(), cc)
		out, err := exec.Command(cc, "-O1", "-g", "-fsanitize=undefined", "-fno-sanitize-recover=undefined", "-fno-sanitize=alignment",
			"-I/usr/include/dpdk", "-I/usr/include/"+triplet+"/dpdk", "-o", bin, "testdata/addresses.c",
			"-lrte_eal", "-lrte_log", "-lrte_ethdev", "-lrte_mempool", "-lrte_mbuf", "-lrte_ring").CombinedOutput()
		if err != nil {
			t.Logf("%s: no program with the sanitizer: %v\n%s", cc, err, out)
			continue
		}
		ran = true
		if out, err := exec.Command(bin).CombinedOutput(); err != nil || !strings.Contains(string(out), "all were refused") {
			t.Errorf("%s: %v\n%s", cc, err, out)
		}
	}
	if !ran {
		if os.Getenv("PACKETIO_CONFORM_REQUIRED") != "" {
			t.Fatal("no compiler has the sanitizer")
		}
		t.Skip("no compiler has the sanitizer")
	}
}
