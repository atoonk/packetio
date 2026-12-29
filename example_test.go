package packetio_test

import (
	"errors"
	"log"

	"github.com/atoonk/packetio"
)

// Forwarding from several receive queues on one transmit queue. A descriptor does
// not say which queue its frame is from, so the program writes that down, by
// frame, and looks it up when the frame comes back.
func ExampleTxQueue_reclaim() {
	var dev packetio.Device // opened with several receive queues

	tx := dev.TxQueue(0)
	region := tx.Region()
	size := uint64(region.FrameSize())
	owner := make([]uint8, uint64(len(region.Bytes()))/size)
	var back []packetio.Desc

	forward := func() {
		for i := 0; i < dev.NumRxQueues(); i++ {
			rx := dev.RxQueue(i)
			descs := rx.Receive(64)
			for _, d := range descs {
				// Rewrite the packet in place: region.Frame(d).
				owner[d.Addr/size] = uint8(i)
			}

			// What Transmit does not take is still ours. Drop it, or keep it and
			// send it again later.
			sent := tx.Transmit(descs)
			rx.Recycle(descs[sent:])
		}

		// Each frame goes back to the queue it came from.
		back = tx.Reclaim(256, back[:0])
		for i := range back {
			dev.RxQueue(int(owner[back[i].Addr/size])).Recycle(back[i : i+1])
		}
		for i := 0; i < dev.NumRxQueues(); i++ {
			rx := dev.RxQueue(i)
			rx.Fill(rx.NumFreeFillSlots())
		}
	}

	for {
		forward()
	}
}

// Forwarding through memory of one's own. Copy in, change, copy out: no frame changes
// hands. A queue that does not have the two calls does this with Receive and SendFunc.
func ExampleBatchTransmitter() {
	var dev packetio.Device // opened with one receive and one transmit queue

	r, ok1 := dev.RxQueue(0).(packetio.BatchReceiver)
	t, ok2 := dev.TxQueue(0).(packetio.BatchTransmitter)
	if !ok1 || !ok2 {
		return
	}
	mem, batch := make([]byte, 32*2048), make([]packetio.Desc, 32)
	for total := 0; ; {
		dropped, err := copyForward(r, t, mem, batch)
		if total += dropped; err != nil {
			log.Printf("%d packets dropped: %v", total, err)
			return
		}
	}
}

func rewrite(pkt []byte) {}

func copyForward(r packetio.BatchReceiver, t packetio.BatchTransmitter, mem []byte, batch []packetio.Desc) (dropped int, err error) {
	const size = 2048 // len(mem) is at least 32*size
	batch = batch[:32]
	for i := range batch { // each time: Len is the length of the last packet
		batch[i] = packetio.Desc{Addr: uint64(i * size), Len: size}
	}
	n, dropped, err := r.ReceiveInto(mem, batch) // dropped were longer than size
	// Whatever err is, these n are good.
	for _, d := range batch[:n] {
		rewrite(mem[d.Addr:][:d.Len])
	}
	for tries := 0; n > 0 && tries < 3; {
		sent, err := t.TransmitFrom(mem, batch[:n])
		switch {
		case errors.Is(err, packetio.ErrBadLength):
			sent++ // skip this one: t cannot send a packet as long as that
			dropped++
		case err != nil:
			return dropped + n - sent, err // the queue has failed
		default:
			tries++
		}
		batch, n = batch[sent:], n-sent
	}
	return dropped + n, err // there was no room for the last n; err is from ReceiveInto
}
