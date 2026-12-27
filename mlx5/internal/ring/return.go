package ring

import (
	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/internal/fifo"
	"github.com/atoonk/packetio/internal/pool"
)

// Return deals with frames the NIC has finished with, as Complete finds them,
// and reports how many there were. Those of p, the queue's own, go back there.
// Those of another queue are held for Reclaim: that queue may be driven by
// another goroutine, so its free list is not for this one to touch.
func (t *Tx) Return(max int, p *pool.Frames) int {
	t.finished = t.Complete(max, t.finished[:0])
	if p.PushDescs(t.finished) {
		// All this queue's own, and none that Reclaim would give the caller.
		return len(t.finished)
	}
	for _, d := range t.finished {
		if frame := p.Base(d.Addr); p.Owns(frame) {
			p.Push(frame)
			continue
		}
		if t.held.Cap() == 0 {
			// Made when first needed, for a queue that never forwards has no
			// use for it. It can not outgrow this: see room.
			t.held = fifo.New[packetio.Desc](len(t.slots))
		}
		t.held.Push(d)
	}
	t.heldN.Store(int64(t.held.Len()))
	return len(t.finished)
}

// Reclaim appends finished frames to out for the caller: the held ones, and then
// those Complete finds. Frames of p that the caller never had, because SendFunc
// sent them, go back to p. It also returns how many frames it dealt with, which
// max bounds as it does for Complete.
func (t *Tx) Reclaim(max int, p *pool.Frames, out []packetio.Desc) ([]packetio.Desc, int) {
	if max <= 0 {
		return out, 0
	}
	// The oldest first, or a queue that sends without a pause would keep the
	// frames of another from ever coming back.
	n := min(max, t.held.Len())
	if n > 0 {
		for i := 0; i < n; i++ {
			out = append(out, t.held.Pop())
		}
		t.heldN.Store(int64(t.held.Len()))
	}
	from := len(out)
	out = t.Complete(max-n, out)
	n += len(out) - from
	if !p.TellsApart() {
		return out, n
	}
	keep := out[:from]
	for _, d := range out[from:] {
		if frame := p.Base(d.Addr); p.Owns(frame) && !p.Lent(frame) {
			p.Push(frame)
			continue
		}
		keep = append(keep, d)
	}
	return keep, n
}

// NumHeld is how many finished frames of other queues wait for Reclaim. It may
// be called from any goroutine.
func (t *Tx) NumHeld() int { return int(t.heldN.Load()) }

// Abandon says that the hardware queue is gone. Nothing reads the frames that
// were on their way any more, so they are all finished, and Complete returns
// them without looking at the queue's memory, which is gone as well.
func (t *Tx) Abandon() { t.abandoned = true }

// room is how many more packets there are slots for. A held frame takes up one
// as well, or a caller that never reclaims would go on until every other queue
// had no frames left.
func (t *Tx) room() uint32 {
	return uint32(len(t.slots)) - (t.slotTail - t.slotHead) - uint32(t.held.Len())
}
