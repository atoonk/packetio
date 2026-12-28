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
	// out about its checksums, as it does for Receive. Nothing else changes: not
	// Addr, not the other entries, and no byte of mem that is not part of a
	// packet. To use an entry again, set Len back to the room there is.
	//
	// Every entry has to have room for at least a byte and lie inside mem. All
	// are checked first, and one that does not is ErrBadLength, with no packet
	// touched. The caller sees to it that they do not overlap. mem must not be the
	// Region of a device: the copies could land in frames that the NIC, or the queue
	// itself, is using.
	//
	// A packet that is longer than the entry it would go to is dropped and counted
	// in tooLong, and the next one gets that entry. One that is damaged or lies across
	// several frames is dropped too, and may be in neither count.
	//
	// The entries are for as many packets as there are, dropped ones included, so the
	// call always ends. For a few entries a queue may take a group of packets from the
	// NIC, and keeps the good ones it has no entry for until the next call.
	//
	// It does not wait for packets, and may return fewer than are there. Packets
	// that Poll or NumReceived have found come first.
	//
	// The caller owns no frame afterwards, and need not call Fill or Recycle: the
	// queue gives the NIC every frame it has. Frames from Receive stay the
	// caller's.
	//
	// ErrBadLength and ErrClosed mean that nothing was touched. After ErrBadLength
	// the queue works on. Any other error is the one Err returns from then on, and
	// the first n entries are good all the same.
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
	// Fewer than all without an error means that there is no room for more now: the
	// ring is full, the queue offers the driver little after it has refused packets, or
	// no frame is free. It does not wait, so give the rest again, from[n:], or drop it. A
	// driver may make room only when it is given packets, so one more try at once can
	// help. Do not go on for ever: with the link down there may never be room, and
	// frames the caller has from Alloc come back only when it sends or frees them.
	//
	// mem and from are only read, and are the caller's again when the call
	// returns, also those of accepted packets. So mem may be the Region of
	// another device, and from what Receive returned there, for as long as the
	// caller owns those frames and that device is open.
	//
	// An entry with no bytes, not inside mem, or longer than a frame can carry
	// is ErrBadLength. One with OptContinued is ErrUnsupported: a packet has to
	// be in one piece. The error is only returned when every packet before that
	// entry was accepted, so the entry it is about is always from[n]. For
	// ErrBadLength or ErrUnsupported, discard the offending packet before retrying. If
	// it spans several descriptors, skip through the first descriptor without
	// OptContinued, inclusive.
	//
	// Any other error is the one Err returns from then on. The first n were sent all the
	// same; it may be more of them if the driver broke its own rules. Stop using the queue then:
	// a later call may still send, where a queue has several hardware rings.
	//
	// The NIC is asked to compute checksums only on a device that was opened with
	// checksum offload, as with SendFunc. A packet that the queue cannot parse is then
	// sent as it is, with the checksums it has. Other Options are ignored.
	//
	// It reclaims finished frames as SendFunc does, and may be called inside the
	// callback of SendFunc. These packets leave nothing to Free or Reclaim. Frames
	// that the caller gave to Transmit still come back as they do otherwise.
	TransmitFrom(mem []byte, from []Desc) (n int, err error)
}
