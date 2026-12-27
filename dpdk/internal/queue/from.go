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
	var n int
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
func (t *Tx) copyFrames(mem []byte, from []packetio.Desc) int {
	t.Complete(t.NumInFlight())
	work := t.work
	if work == nil { // inside the callback of SendFunc, whose batch is in it
		if t.inner == nil {
			t.inner = newSendWork(t.cfg.Depth)
		}
		work = t.inner
	}
	frames := t.takeFrames(len(from), work.frames[:0])
	if len(frames) == 0 {
		return 0
	}
	valid, sent := t.cfg.Copier.CopyFrames(mem, from, frames, work.mbufs, &t.Stats.Tx)
	if valid > 0 {
		t.took(sent, valid)
		if sent == 0 {
			t.Stats.RingFull.Add(1)
		}
	}
	for _, frame := range frames[sent:] {
		t.pool.Push(frame)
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
