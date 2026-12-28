package queue

import (
	"errors"

	"github.com/atoonk/packetio/internal/pool"
)

// The checked build (-tags packetio_checked) knows which mbufs the driver has, and not only
// how many. It finds a driver that frees one twice and keeps another, or one that it was
// refused. In the normal build all of this compiles to nothing.

var errFreedNotOut = errors.New("the driver freed a frame that it did not have")

// lentFrame is where lent has the frame of an mbuf, or false if va is not exactly one.
func (t *Tx) lentFrame(va uint64) (int, bool) {
	off, ok := t.offsetOfVA(va)
	if !ok || off != t.mbufOf(uint64(off)) {
		return 0, false
	}
	return off / t.l.Stride, true
}

// lend notes what the driver took.
func (t *Tx) lend(mbufs []uint64) {
	if !pool.Checked() {
		return
	}
	if t.lent == nil {
		t.lent = make([]bool, int(t.regionLen)/t.l.Stride)
	}
	for _, va := range mbufs {
		if i, ok := t.lentFrame(va); ok {
			t.lent[i] = true
		}
	}
}

// allLent ends the queue unless the n mbufs that wait in the returned ring are different
// ones and the driver had them, whichever queue they belong to. What frames refuses in any
// case, and has a better error for, is left to it.
func (t *Tx) allLent(n int) bool {
	if !pool.Checked() || n == 0 {
		return true
	}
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

// tookBack notes the last n mbufs that were taken out of the returned ring.
func (t *Tx) tookBack(n int) {
	if pool.Checked() {
		for ; n > 0; n-- {
			if i, ok := t.lentFrame(t.cfg.Returned.taken(n)); ok {
				t.lent[i] = false
			}
		}
	}
}
