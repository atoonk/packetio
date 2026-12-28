//go:build linux && cgo && dpdk && (amd64 || arm64)

package eal

import (
	"testing"

	"github.com/atoonk/packetio/dpdk/internal/burst/fakeport"
)

// A batch goes in calls the driver can take, until one is not taken whole. A count that
// cannot be is told apart, with how many went before it.
func TestTxBurstInSeveralCalls(t *testing.T) {
	fakeport.Install()
	q := Queue{Port: Port(fakeport.Port()), TxMost: 4}
	for _, c := range []struct {
		took []int
		want int
	}{{[]int{4, 4, 2}, 10}, {[]int{4, 0}, 4}, {[]int{4, 3}, 7}, {[]int{5}, ^0}, {[]int{4, 4, 3}, ^8}} {
		calls := 0
		fakeport.Drive(func(mbufs []uint64) int { calls++; return c.took[calls-1] })
		if got := q.TxBurst(make([]uint64, 10)); got != c.want || calls != len(c.took) {
			t.Errorf("a driver that says %v: %d in %d calls, want %d", c.took, got, calls, c.want)
		}
	}
	fakeport.Drive(nil)
}
