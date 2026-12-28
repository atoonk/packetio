// Package count holds what Go and C tell each other about a queue: the counters of a
// transmit queue that both add to, and the result of a receive. It is a package of
// its own because queue and burst both need the types and neither may import the
// other.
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

// Fault is what a driver did wrong with a batch it was given to send, or 0. C has counted
// nothing of that batch then.
type Fault int

const (
	Mixed   Fault = 1 + iota // it took some, but not the first ones
	Freed                    // it freed the first one that it says it did not take
	TooMany                  // it says that it took more than it was offered
)

// Into is what one receive into the caller's memory did.
type Into struct {
	Bad     bool   // an entry was no good, and nothing else happened
	Got     int    // mbufs the driver gave
	Seen    int    // how many of them were dealt with
	N       int    // packets copied
	TooLong int    // packets dropped because their entry had no room
	Lost    int    // buffers the supply had no room for
	TooMany bool   // the driver says it gave more than it was asked for
	Bytes   uint64 // in the packets, dropped ones too
}
