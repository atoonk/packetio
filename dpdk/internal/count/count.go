// Package count holds what Go and C tell each other about a queue: the counters of a
// transmit queue that both add to, the result of a receive, and where a ring begins and ends. It is a package of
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
	Excess                   // more frames wait in the returned ring than were out
)

// Into is what one receive into the caller's memory did.
type Into struct {
	Bad     bool   // an entry was no good, and nothing else happened
	Got     int    // mbufs the driver gave
	Seen    int    // how many of them were copied or dropped; less than Got if Go is to deal with the buffers
	N       int    // packets copied
	TooLong int    // packets dropped because their entry had no room
	Excess  bool   // the driver gave more buffers than it had, and nothing else happened
	TooMany bool   // it says it gave more than it was asked for; the same
	Bytes   uint64 // in the packets, dropped ones too
}

// Index is where a ring begins and ends. struct pio_index in burst.h is the same, and so
// are the last fields of struct pio_ring in shim.h.
type Index struct {
	Head, Tail uint32

	// Lost is how many addresses the driver had no room for in the returned ring. It
	// belongs to the producer. A ring with any lost says nothing about who has what, so
	// everyone who relies on the returned ring looks here too, after Tail: see failed in queue.go.
	Lost uint32
}
