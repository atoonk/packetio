//go:build linux && cgo && dpdk && (amd64 || arm64)

package dpdk_test

import (
	"testing"

	"github.com/atoonk/packetio"
)

// A closed device gives out no memory, also through a Region somebody kept.
func TestCloseEmptiesTheRegion(t *testing.T) {
	needRoot(t)
	for i := 0; i < 3; i++ { // reopen too
		d, err := open(t)
		if err != nil {
			t.Fatal(err)
		}
		r, q := d.Region(), d.Tx(0)
		if n, err := q.SendFunc(8, func(int, []byte) int { return 60 }); n != 8 || err != nil {
			t.Fatalf("sent %d, %v", n, err)
		}
		if len(r.Frame(packetio.Desc{Addr: 0, Len: 60})) != 60 {
			t.Fatal("no frame while open")
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		if r.Bytes() != nil || q.Region().Bytes() != nil || r.Frame(packetio.Desc{Len: 60}) != nil || r.Writable(packetio.Desc{}) != nil {
			t.Fatal("a closed device still gives out memory")
		}
		if n, err := q.SendFunc(1, func(int, []byte) int { return 60 }); n != 0 || err != packetio.ErrClosed {
			t.Fatalf("sent %d, %v", n, err)
		}
	}
}
