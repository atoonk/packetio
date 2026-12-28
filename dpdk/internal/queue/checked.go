package queue

import (
	"errors"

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

// lend notes what the driver took.
func (t *Tx) lend(mbufs []uint64) { t.setLent(mbufs, true) }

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
	t.lend(a)
	t.lend(b)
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
