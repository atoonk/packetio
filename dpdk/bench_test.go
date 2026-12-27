//go:build linux && cgo && dpdk && (amd64 || arm64)

package dpdk_test

import (
	"fmt"
	"testing"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk"
)

// What a packet costs in this backend, with a driver that does nothing: sending
// with SendFunc, with Alloc and Transmit, forwarding with a copy into SendFunc's
// frames, forwarding without one, and that with a SendFunc in between. ns/op is per packet sent.
//
// Every case has a device of its own, because a queue does more work once it has
// been used in both ways.
func BenchmarkTxQueue(b *testing.B) {
	const batch = 32
	build := func(int, []byte) int { return 60 }
	for _, c := range []struct {
		name                    string
		own, alloc, relay, copy bool
	}{
		{name: "SendFunc", own: true},
		{name: "copy", copy: true},
		{name: "alloc", alloc: true},
		{name: "forward", relay: true},
		{name: "mixed", own: true, relay: true},
	} {
		for _, rings := range []int{1, 4} {
			b.Run(fmt.Sprintf("%s/rings=%d", c.name, rings), func(b *testing.B) {
				name, opts := device()
				d, err := dpdk.Open(name, append(opts, dpdk.WithRxQueues(1), dpdk.WithFrames(16384),
					dpdk.WithRingsPerQueue(rings))...)
				if err != nil {
					b.Skipf("open: %v", err)
				}
				defer d.Close()
				tx, rx := d.Tx(0), d.Rx(0)
				back := make([]packetio.Desc, 0, 1024)
				region := d.Region()
				var got []packetio.Desc
				rx.Fill(rx.NumFreeFillSlots())
				send := func(descs []packetio.Desc) int {
					for i := range descs {
						descs[i].Len = 60
					}
					return tx.Transmit(descs)
				}
				round := func() (sent int) {
					if c.relay {
						rx.Fill(rx.NumFreeFillSlots())
						sent += send(rx.Receive(batch))
						back = tx.Reclaim(batch, back[:0])
						rx.Recycle(back)
					}
					if c.copy {
						got = rx.Receive(batch)
						n, _ := tx.SendFunc(len(got), func(i int, b []byte) int {
							return copy(b, region.Frame(got[i])[:60])
						})
						rx.Recycle(got)
						rx.Fill(rx.NumFreeFillSlots())
						sent += n
					}
					if c.alloc {
						tx.Complete(batch)
						sent += send(tx.Alloc(batch))
					}
					if c.own {
						n, _ := tx.SendFunc(batch, build)
						sent += n
					}
					return sent
				}
				for i := 0; i < 100; i++ {
					round()
				}
				b.ReportAllocs()
				b.ResetTimer()
				for sent := 0; sent < b.N; {
					n := round()
					if n == 0 {
						b.Fatalf("nothing sent after %d packets: %v", sent, tx.Err())
					}
					sent += n
				}
			})
		}
	}
}
