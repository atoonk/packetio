package packetio

// BatchReceiver is implemented by a receive queue that can copy packets straight
// into the caller's memory. Use it through a type assertion:
//
//	if r, ok := rq.(packetio.BatchReceiver); ok {
//	        n, tooLong, err := r.ReceiveInto(mem, into)
//	}
//
// It is for a caller who copies every packet into buffers of its own anyway. The
// queue then keeps its frames, and one call takes the place of Receive, the copies,
// Recycle and Fill.
type BatchReceiver interface {
	RxQueue

	// ReceiveInto copies waiting packets into mem, one for each entry of into,
	// in the order they arrived. On entry Addr is where in mem a packet may go,
	// counted from its start, and Len is the room there. For the first n entries
	// Len is then the length of the packet, and Options says what the NIC found
	// out about its checksums, as it does for Receive. Unless the queue
	// fails nothing else changes: not Addr, not the other entries, and no byte of mem
	// that is not part of a packet. To use an entry again, set Len back to the room
	// there is, or it only has room for a packet as long as the last one.
	//
	// Every entry has to have room for at least a byte and lie inside mem. All
	// are checked first, and one that does not is ErrBadLength, with no packet
	// touched. Two things are not checked, and are up to the caller. The entries must
	// not overlap. And mem must not be the Region of any device, this one included:
	// the copies could land in frames that a NIC or a queue is using.
	//
	// A packet that is longer than the entry it would go to is dropped and counted
	// in tooLong, and the next packet gets that entry. An entry of 2048 bytes has room
	// for any packet of a link with an MTU of 1500. A packet that lies across several
	// frames, or that does not fit in its frame, is dropped too. It may be missing from
	// both counts. A packet with a wrong checksum is not dropped: it comes without
	// OptChecksumOK.
	//
	// n+tooLong is never more than len(into). The queue may take more packets than that from
	// the NIC if there are only a few entries. It keeps the good ones for the next call.
	// Those that lie across several frames or do not fit in one it drops at once.
	//
	// It does not wait for packets. It may return fewer than have arrived, or none, so
	// a short count does not mean that the queue is empty. Packets that Poll or
	// NumReceived have found come first.
	//
	// The caller owns no frame afterwards, and need not call Fill or Recycle: the
	// queue gives the NIC every frame it has. Frames from Receive stay the
	// caller's.
	//
	// ErrBadLength and ErrClosed mean that nothing was touched. After ErrBadLength
	// the queue works on. Any other error is the one Err returns from then on. The
	// first n entries and their packets are good all the same, but the entries after
	// them, and the memory these name, may have been written to.
	ReceiveInto(mem []byte, into []Desc) (n, tooLong int, err error)
}

// BatchTransmitter is implemented by a transmit queue that can send copies of
// packets in the caller's memory. Use it through a type assertion:
//
//	if t, ok := tq.(packetio.BatchTransmitter); ok {
//	        n, err := t.TransmitFrom(mem, from)
//	}
//
// It is SendFunc for packets that exist already: the frames are the queue's own,
// and the caller never sees them.
type BatchTransmitter interface {
	TxQueue

	// TransmitFrom copies packets out of mem and sends them. Each entry says
	// where in mem a packet starts, counted from its start, and how long it is.
	// It returns how many were accepted, always a prefix, also beside an error.
	//
	// Fewer than all without an error means that there is no room for more now. The
	// ring is full, no frame is free, or the driver has just refused packets and the
	// queue offers it fewer for a while. The call does not wait. Send the rest again,
	// from[n:], or drop it. It can help to try once more at once, because some drivers
	// make room only when they are given packets. Do not try for ever: with the link
	// down there may never be room.
	//
	// mem and from are only read. When the call returns the caller may change them,
	// because accepted packets have been copied. mem may be the Region of a device,
	// this one or another, and from what Receive returned there. The caller has to own
	// those frames during the call, and recycles them afterwards.
	//
	// An entry with no bytes, not inside mem, or longer than a frame can carry
	// is ErrBadLength. A shorter one than an Ethernet header is not: the NIC or its
	// driver may drop it, and it counts as sent. One with OptContinued is ErrUnsupported: a packet has to
	// be in one piece. The error is only returned when every packet before that
	// entry was accepted, so the entry it is about is always from[n]. For
	// ErrBadLength or ErrUnsupported, discard the offending packet before retrying. If
	// it spans several descriptors, skip through the first descriptor without
	// OptContinued, inclusive.
	//
	// After any other error the queue is out of service, and Err returns the same error.
	// The first n packets were sent. If the driver broke its own rules, some behind them
	// may have been sent too. Do not call again, even if a call may still send something
	// because the queue has several hardware rings.
	//
	// Checksums are sent as they are in the packet. Only on a device that was opened with
	// checksum offload is the NIC asked to compute them, as with SendFunc, and then not
	// for packets that the queue cannot parse. Options other than OptContinued are
	// ignored.
	//
	// It reclaims finished frames as SendFunc does, and may be called inside the
	// callback of SendFunc. These packets leave nothing to Free or Reclaim. Frames
	// that the caller gave to Transmit still come back as they do otherwise.
	TransmitFrom(mem []byte, from []Desc) (n int, err error)
}
