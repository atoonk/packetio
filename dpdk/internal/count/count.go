// Package count holds the counters of a transmit queue that Go and C both add
// to. It is a package of its own because queue and burst both need the type and
// neither may import the other.
package count

import "sync/atomic"

// Tx is written by the queue's owner alone, from Go or inside a call into C,
// and read by anyone. C stores to it without a locked instruction, which the
// single writer makes safe: see pio_count in burst.c. struct pio_tx_count is
// this, field for field.
type Tx struct {
	Packets   atomic.Uint64
	Bytes     atomic.Uint64
	Batches   atomic.Uint64
	Completed atomic.Uint64
	InFlight  atomic.Int64
}
