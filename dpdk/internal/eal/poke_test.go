//go:build linux && cgo && dpdk && (amd64 || arm64)

package eal

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

// TestPokeAsksForAsManyAsItSays has a rte_eth_tx_done_cleanup of its own under Poke, which
// writes down what it is asked. To the drivers of TxCleanupMiscounts zero would mean all.
func TestPokeAsksForAsManyAsItSays(t *testing.T) {
	const inside = "PACKETIO_TEST_POKE"
	if os.Getenv(inside) != "" {
		for _, held := range []int{0, 31, 32, 100} {
			Queue{Port: 7, Index: 3, TxCleanup: true, TxCleanupPart: true}.Poke(held)
		}
		Queue{Port: 8, Index: 4, TxCleanup: true}.Poke(100)
		return
	}
	dir := t.TempDir()
	src, lib := filepath.Join(dir, "cleanup.c"), filepath.Join(dir, "cleanup.so")
	if err := os.WriteFile(src, []byte(`#include <stdint.h>
#include <stdio.h>
int rte_eth_tx_done_cleanup(uint16_t port, uint16_t queue, uint32_t most)
{
	fprintf(stderr, "asked %d %d %u\n", port, queue, most);
	return 0;
}
`), 0o600); err != nil {
		t.Fatal(err)
	}
	cc := os.Getenv("CC")
	if cc == "" {
		cc = "cc"
	}
	if out, err := exec.Command(cc, "-shared", "-fPIC", "-o", lib, src).CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestPokeAsksForAsManyAsItSays$")
	cmd.Env = append(os.Environ(), inside+"=1", "LD_PRELOAD="+lib)
	var asked lines
	cmd.Stderr = &asked
	if err := cmd.Run(); err != nil {
		t.Fatalf("%v\n%s", err, asked)
	}
	if want := "asked 7 3 1\nasked 7 3 69\nasked 8 4 0\n"; string(asked) != want {
		t.Errorf("it was\n%swant\n%s", asked, want)
	}
}

type lines []byte

func (l *lines) Write(b []byte) (int, error) { *l = append(*l, b...); return len(b), nil }
