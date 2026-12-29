package queue

import (
	"errors"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/internal/pool"
)

// The checked build (-tags packetio_checked) knows which mbufs the driver has, and not only
// how many. It finds a driver that frees one twice and keeps another, or one that it was
// refused. In the normal build all of this compiles to nothing: each function that is called
// for every batch only asks which build it is, so that it can be inlined.

var errFreedNotOut = errors.New("the driver freed a frame that it did not have" + orTwoUsers)

// lentFrame is where lent has the frame of an mbuf, or false if va is not exactly one.
func (t *Tx) lentFrame(va uint64) (int, bool) {
	off, ok := t.offsetOfVA(va)
	if !ok || off != t.mbufOf(uint64(off)) {
		return 0, false
	}
	return off / t.l.Stride, true
}

// lend notes that the driver took the first n of these frames. They are named by where they
// start, from before the driver had the batch: it may write to the array of mbufs.
func (t *Tx) lend(frames []uint64, n int) {
	if pool.Checked() {
		for _, frame := range frames[:n] {
			t.lent[frame/uint64(t.l.Stride)] = true
		}
	}
}

// lendDescs is lend for the frames that descriptors are in.
func (t *Tx) lendDescs(descs []packetio.Desc, n int) {
	if pool.Checked() {
		for _, d := range descs[:n] {
			t.lent[t.frameOf(d.Addr)/uint64(t.l.Stride)] = true
		}
	}
}

// offered is, for lend, the frames of a batch that begins with the first reuse mbufs in the
// returned ring. The normal build does not need them.
func (t *Tx) offered(reuse int, frames []uint64) []uint64 {
	if !pool.Checked() {
		return nil
	}
	return t.frontFrames(reuse, frames)
}

func (t *Tx) frontFrames(n int, frames []uint64) []uint64 {
	all := t.batchOf[:0]
	a, b := t.cfg.Returned.front(n)
	for _, vas := range [][]uint64{a, b} {
		for _, va := range vas {
			i, _ := t.lentFrame(va) // if it is no frame, C sends nothing
			all = append(all, uint64(i*t.l.Stride))
		}
	}
	t.batchOf = append(all, frames...)
	return t.batchOf
}

// inGo is whether a batch of n has to be sent without C, which cannot look between two calls of
// the driver at which frames have come back. The checked build does that, in offer.
func (t *Tx) inGo(n int) bool { return pool.Checked() && t.cfg.Most > 0 && n > t.cfg.Most }

// lentSoFar is mayOffer for the next call of the same batch, of which the driver has taken the
// first sent of descs: one of the frames that it gets next may have come back too early.
func (t *Tx) lentSoFar(descs []packetio.Desc, sent int) bool {
	t.lendDescs(descs, sent)
	return t.allLent(t.cfg.Returned.Len())
}

// setLent notes that the driver has mbufs, or not any more.
func (t *Tx) setLent(mbufs []uint64, lent bool) {
	if pool.Checked() {
		t.noteLent(mbufs, lent)
	}
}

func (t *Tx) noteLent(mbufs []uint64, lent bool) {
	for _, va := range mbufs {
		if i, ok := t.lentFrame(va); ok {
			t.lent[i] = lent
		}
	}
}

// setFrontLent is setLent for the first n mbufs in the returned ring. It is for before they
// are taken out: afterwards the driver may write others there.
func (t *Tx) setFrontLent(n int, lent bool) {
	if pool.Checked() {
		t.noteFrontLent(n, lent)
	}
}

func (t *Tx) noteFrontLent(n int, lent bool) {
	a, b := t.cfg.Returned.front(n)
	t.noteLent(a, lent)
	t.noteLent(b, lent)
}

// allLent ends the queue unless the n mbufs that wait in the returned ring are different
// ones and the driver had them, whichever queue they belong to. What collect refuses in any
// case, and has a better error for, is left to it.
func (t *Tx) allLent(n int) bool { return !pool.Checked() || n == 0 || t.areLent(n) }

func (t *Tx) areLent(n int) bool {
	good := true
	a, b := t.cfg.Returned.front(n)
	for _, vas := range [][]uint64{a, b} {
		for _, va := range vas {
			i, ok := t.lentFrame(va)
			if !ok || !t.shared && !t.pool.Owns(uint64(i*t.l.Stride)) {
				continue
			}
			good = good && t.lent[i]
			t.lent[i] = false // so that a second one is found
		}
	}
	if !good {
		t.fail(errFreedNotOut)
		return false
	}
	t.setLent(a, true)
	t.setLent(b, true)
	return true
}

// gone is how many frames of a batch are not the caller's any more: the sent ones, which
// have been counted, or all n if the driver has freed any that it refused. Only the checked
// build looks for that.
func (t *Tx) gone(sent, n int) int {
	if !pool.Checked() || sent == n {
		return sent
	}
	return t.goneAll(sent, n)
}

func (t *Tx) goneAll(sent, n int) int {
	if t.allLent(t.cfg.Returned.Len()) {
		return sent
	}
	t.Stats.InFlight.Add(int64(n - sent))
	return n
}
