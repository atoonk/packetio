package packetio_test

import "github.com/atoonk/packetio"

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
