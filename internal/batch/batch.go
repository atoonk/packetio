// Package batch does what packetio.BatchReceiver and packetio.BatchTransmitter
// describe with the methods that every queue has. It is what those contracts mean
// in the plainest form: the conformance suite runs the same checks on it as on a
// queue that has methods of its own.
package batch

import (
	"errors"
	"fmt"

	"github.com/atoonk/packetio"
)

// Inside reports whether an entry has at least one byte and is inside size bytes of
// memory. It subtracts, so that nothing can overflow.
func Inside(d packetio.Desc, size int) bool {
	m := uint64(size)
	return d.Len != 0 && d.Addr < m && uint64(d.Len) <= m-d.Addr
}

// CheckInto returns an error for the first entry nothing can be received into.
func CheckInto(mem []byte, into []packetio.Desc) error {
	for i, d := range into {
		if !Inside(d, len(mem)) {
			return fmt.Errorf("%w: entry %d is room for %d bytes at %d, in memory of %d bytes",
				packetio.ErrBadLength, i, d.Len, d.Addr, len(mem))
		}
	}
	return nil
}

// CheckFrom returns an error if entry i of a batch, which is d, cannot be sent
// from mem in a frame that carries room bytes.
func CheckFrom(mem []byte, i int, d packetio.Desc, room uint64) error {
	switch {
	case !Inside(d, len(mem)):
		return fmt.Errorf("%w: entry %d is a packet of %d bytes at %d, in memory of %d bytes",
			packetio.ErrBadLength, i, d.Len, d.Addr, len(mem))
	case uint64(d.Len) > room:
		return fmt.Errorf("%w: entry %d is a packet of %d bytes, and a frame carries %d",
			packetio.ErrBadLength, i, d.Len, room)
	case d.Options&packetio.OptContinued != 0:
		return fmt.Errorf("%w: entry %d is only a part of a packet", packetio.ErrUnsupported, i)
	}
	return nil
}

// Rx is a queue with ReceiveInto on top of its Receive.
type Rx struct {
	packetio.RxQueue

	// part is whether the last frame was a part of a packet that goes on in the
	// next. Such a packet has no place here, and a call can end inside one.
	part bool
}

// Receive is the queue's own, and notes whether it stopped inside a packet.
func (q *Rx) Receive(max int) []packetio.Desc {
	descs := q.RxQueue.Receive(max)
	if n := len(descs); n > 0 {
		q.part = descs[n-1].Options&packetio.OptContinued != 0
	}
	return descs
}

func (q *Rx) ReceiveInto(mem []byte, into []packetio.Desc) (n, tooLong int, err error) {
	if err := q.Err(); errors.Is(err, packetio.ErrClosed) {
		return 0, 0, err
	}
	if err := CheckInto(mem, into); err != nil {
		return 0, 0, err
	}
	if len(into) == 0 {
		return 0, 0, q.Err()
	}
	q.Fill(q.NumFreeFillSlots())
	descs, bytes := q.RxQueue.Receive(len(into)), q.Region().Bytes()
	for _, d := range descs {
		more := d.Options&packetio.OptContinued != 0
		switch {
		case q.part || more:
			if !more {
				tooLong++
			}
		case d.Len > into[n].Len:
			tooLong++
		default:
			copy(mem[into[n].Addr:][:d.Len], bytes[d.Addr:])
			into[n].Len, into[n].Options = d.Len, d.Options
			n++
		}
		q.part = more
	}
	q.Recycle(descs)
	q.Fill(q.NumFreeFillSlots())
	return n, tooLong, q.Err()
}

// Tx is a queue with TransmitFrom on top of its SendFunc.
type Tx struct{ packetio.TxQueue }

func (q Tx) TransmitFrom(mem []byte, from []packetio.Desc) (int, error) {
	if err := q.Err(); err != nil {
		return 0, err
	}
	good := 0
	var refused error
	for ; good < len(from); good++ {
		if refused = CheckFrom(mem, good, from[good], 1<<32); refused != nil {
			break
		}
	}
	if good == 0 {
		return 0, refused
	}
	n, err := q.SendFunc(good, func(i int, frame []byte) int {
		d := from[i]
		if err := CheckFrom(mem, i, d, uint64(len(frame))); err != nil {
			good, refused = i, err
			return 0
		}
		return copy(frame, mem[d.Addr:][:d.Len])
	})
	if err == nil && n == good {
		err = refused
	}
	return n, err
}

var (
	_ packetio.BatchReceiver    = (*Rx)(nil)
	_ packetio.BatchTransmitter = Tx{}
)
