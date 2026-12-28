package queue

import (
	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/internal/batch"
)

// TransmitFrom sends copies of packets in mem, as packetio.BatchTransmitter describes.
//
// It is SendFunc for packets that exist: the same frames, the same room, and the same
// care after a full ring.
func (t *Tx) TransmitFrom(mem []byte, from []packetio.Desc) (int, error) {
	if t.closed.Load() {
		return 0, packetio.ErrClosed
	}
	if err := t.Dead(); err != nil || len(from) == 0 {
		return 0, err
	}
	var n int // what is known to be sent, also if the queue fails in this call
	if t.cfg.Copier == nil || t.cfg.Checksums {
		n = t.copyDescs(mem, from)
	} else {
		n = t.copyFrames(mem, from)
	}
	err := t.Dead()
	// The first entry that was not sent may be a bad one, and only then is there
	// something to report. It does not matter why the batch ended there.
	if err == nil && n < len(from) {
		err = batch.CheckFrom(mem, n, from[n], t.room())
	}
	return n, err
}

// room is how long a packet in a frame may be.
func (t *Tx) room() uint64 { return t.bufLen - uint64(t.l.Headroom) }

// copyFrames is TransmitFrom in C. No code of the caller's runs in between, so what is
// true when the frames are taken still is when they are sent.
//
// As long as nobody but SendFunc and TransmitFrom has sent anything here, all that the
// driver frees is this queue's own, and C may take it from the ring as it is.
func (t *Tx) copyFrames(mem []byte, from []packetio.Desc) int {
	freed := 0
	if t.shared {
		t.Complete(t.NumInFlight())
	} else {
		freed = t.ready(t.NumInFlight()) // counted when it is known whose frames they are
	}
	room, free := t.roomToBuild(freed), freed+t.pool.Len()
	n := min(len(from), room, free)
	reuse := min(n, freed)
	t.Complete(freed - reuse)
	switch {
	case t.dead.Load() != nil:
		t.Complete(reuse)
		return 0
	case room == 0:
		t.Stats.RingFull.Add(1)
		return 0
	case free == 0:
		t.Stats.PoolEmpty.Add(1)
		return 0
	}
	work := t.work
	if work == nil { // inside the callback of SendFunc, whose batch is in it
		if t.inner == nil {
			t.inner = newSendWork(t.cfg.Depth)
		}
		work = t.inner
	}
	frames := work.frames[:0]
	if reuse < n {
		frames = t.pool.PopOwn(n-reuse, frames)
	}
	valid, sent, fault, ok := t.cfg.Copier.CopyFrames(mem, from, reuse, frames, work.mbufs, &t.Stats.Tx)
	if !ok {
		// The driver has freed something else, and Complete ends the queue for that.
		for _, frame := range frames {
			t.pool.Push(frame)
		}
		t.Complete(reuse)
		return 0
	}
	gone := sent
	if fault != 0 {
		t.completed(reuse)
		gone = valid
		sent = t.broken(fault, sent, valid, work.mbufs, func(i int) (uint64, uint32) {
			if i < reuse {
				return t.cfg.Returned.taken(reuse - i), from[i].Len
			}
			return t.mbufVA + frames[i-reuse], from[i].Len
		})
	} else {
		t.tookBack(reuse)
		t.lend(work.mbufs[:sent])
	}
	if valid > 0 {
		t.took(sent, valid)
		if gone == 0 {
			t.Stats.RingFull.Add(1)
		}
	}
	for _, va := range work.mbufs[gone:n] {
		t.pool.Push(va - t.mbufVA)
	}
	return sent
}

// copyDescs is TransmitFrom by way of SendFunc.
func (t *Tx) copyDescs(mem []byte, from []packetio.Desc) int {
	from = from[:min(len(from), t.cfg.Depth)]
	good := 0
	for good < len(from) && batch.CheckFrom(mem, good, from[good], t.room()) == nil {
		good++
	}
	n, _ := t.SendFunc(good, func(i int, frame []byte) int {
		d := from[i]
		return copy(frame, mem[d.Addr:][:d.Len])
	})
	return n
}
