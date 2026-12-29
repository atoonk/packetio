//go:build linux && cgo && dpdk && (amd64 || arm64)

package eal

import (
	"math/rand"
	"testing"
)

// intelRing frees frames as ixgbe, i40e and ice do in DPDK 23.11 without vector functions.
// The names are the driver's.
type intelRing struct {
	done, asked []bool // the descriptor says so; the card is to say so
	frame       []int  // 0 for none
	sent        map[int]bool
	tail, card  int

	free, nextDD, lastCleaned int
	early, null               bool // freed before it was sent; freed a null pointer
}

const (
	step    = 32 // tx_rs_thresh
	mayKeep = 62 // finished frames: with 63 the driver is asked for 32
)

func newIntelRing(n int) *intelRing {
	r := &intelRing{done: make([]bool, n), asked: make([]bool, n), frame: make([]int, n), sent: map[int]bool{},
		free: n - 1, nextDD: step - 1, lastCleaned: n - 1}
	for i := range r.done {
		r.done[i] = true // as they are reset
	}
	return r
}

func (r *intelRing) put(frame int) {
	r.release(r.tail)
	r.frame[r.tail], r.done[r.tail], r.asked[r.tail] = frame, false, r.tail%step == step-1
	r.tail = (r.tail + 1) % len(r.done)
	r.free--
}

func (r *intelRing) run(n int) {
	for ; n > 0 && r.card != r.tail; n-- {
		r.sent[r.frame[r.card]] = true
		r.done[r.card] = r.asked[r.card]
		r.card = (r.card + 1) % len(r.done)
	}
}

func (r *intelRing) release(i int) int {
	f := r.frame[i]
	if f == 0 {
		return 0
	}
	r.early = r.early || !r.sent[f]
	r.frame[i] = 0
	return 1
}

// wrong is whether a frame was freed too early or was none, or more descriptors are free than
// there are.
func (r *intelRing) wrong() bool { return r.early || r.null || r.free > len(r.done)-1 }

// simple is tx_done_cleanup_simple with tx_free_bufs: no offloads.
func (r *intelRing) simple(most int) (freed int) {
	n := len(r.done)
	if most == 0 || most > n {
		most = n
	}
	for i := 0; i < most-most%step; i += step {
		if n-r.free < step || !r.done[r.nextDD] {
			break
		}
		for k := r.nextDD - step + 1; k <= r.nextDD; k++ {
			r.null = r.null || r.frame[k] == 0
			freed += r.release(k)
		}
		r.free += step
		r.nextDD = (r.nextDD + step) % n
	}
	return freed
}

// full is tx_done_cleanup_full with xmit_cleanup: with offloads.
func (r *intelRing) full(most int) (freed int) {
	n := len(r.done)
	if most == 0 {
		most = n
	}
	at, clean := (r.tail+1)%n, r.free
	for freed < most {
		for ; clean > 0 && freed < most && at != r.tail; clean-- {
			freed += r.release(at)
			at = (at + 1) % n
		}
		if step > n-r.free || at == r.tail || freed == most {
			break
		}
		to := (r.lastCleaned + step) % n
		if !r.done[to] {
			break
		}
		r.done[to], r.lastCleaned = false, to
		r.free += step
		clean = step
	}
	return freed
}

func TestCleanupThatMiscounts(t *testing.T) {
	q := Queue{TxCleanup: true, TxCleanupPart: true}
	for name, cleanup := range map[string]func(*intelRing, int) int{"simple": (*intelRing).simple, "full": (*intelRing).full} {
		// run says whether it went wrong, and how many frames are left when all are sent.
		run := func(seed int64, ask func(held int) (int, bool)) (wrong bool, kept int) {
			rnd := rand.New(rand.NewSource(seed))
			r := newIntelRing(128)
			held := func() (n int) {
				for _, f := range r.frame {
					if f != 0 {
						n++
					}
				}
				return n
			}
			for next := 1; next < 3000; {
				for range rnd.Intn(40) {
					if r.free > 0 {
						r.put(next)
						next++
					}
				}
				if rnd.Intn(2) == 0 {
					r.run(rnd.Intn(60))
				}
				if n := held(); n > 0 {
					if most, call := ask(n); call {
						cleanup(r, most)
					}
				}
				if r.wrong() {
					return true, 0
				}
			}
			r.run(len(r.done))
			if most, call := ask(held()); call {
				cleanup(r, most)
			}
			return r.wrong(), held()
		}
		wrong := 0
		for seed := range int64(200) {
			if bad, _ := run(seed, func(held int) (int, bool) { _, most, ok := Queue{TxCleanup: true}.poke(held); return most, ok }); bad {
				wrong++
			}
			bad, kept := run(seed, func(held int) (int, bool) { _, most, ok := q.poke(held); return most, ok })
			if bad || kept > mayKeep {
				t.Fatalf("%s, seed %d: went wrong %v, and at the end %d finished frames were kept", name, seed, bad, kept)
			}
		}
		if wrong < 20 {
			t.Errorf("%s: asked for all, it went wrong %d times in 200, so this does not test much", name, wrong)
		}
	}
}

// The same for each number of frames around a multiple of 32, on a ring that has just
// started, after the card has sent them all.
func TestCleanupAroundAStep(t *testing.T) {
	q := Queue{TxCleanup: true, TxCleanupPart: true}
	kept := 0
	for name, cleanup := range map[string]func(*intelRing, int) int{"simple": (*intelRing).simple, "full": (*intelRing).full} {
		for _, frames := range []int{1, 30, 31, 32, 33, 62, 63, 64, 65, 95, 96, 97, 126} {
			r := newIntelRing(128)
			for i := range frames {
				r.put(i + 1)
			}
			r.run(frames)
			left := frames
			for range 5 { // asking again and again must not go wrong either
				if _, most, ok := q.poke(left); ok {
					left -= cleanup(r, most)
				}
			}
			if r.wrong() || left > mayKeep {
				t.Errorf("%s, %d frames: wrong %v, and %d are kept", name, frames, r.wrong(), left)
			}
			kept = max(kept, left)
		}
	}
	if kept != mayKeep {
		t.Errorf("at most %d are kept, and the documentation says up to %d", kept, mayKeep)
	}
}

// With offloads a packet can take a second descriptor, for what the card is to compute, so 31
// descriptors may be fewer than 31 frames. Asked for all whole steps of 32 frames, the driver
// then goes on to a descriptor that is not in use. That is why cleanupMost asks for fewer, also
// if without offloads some more could be had: which way a queue goes the driver does not say.
func TestCleanupWithTwoDescriptorsAPacket(t *testing.T) {
	q := Queue{TxCleanup: true, TxCleanupPart: true}
	for name, ask := range map[string]func(held int) int{
		"cleanupMost": func(held int) int { _, most, _ := q.poke(held); return most },
		"whole steps": func(held int) int { return held - held%step },
	} {
		wrong := 0
		for frames := 1; frames <= 63; frames++ {
			r := newIntelRing(128)
			for i := range frames {
				if i != step/2 { // one needs nothing computed
					r.put(0)
				}
				r.put(i + 1)
			}
			r.run(2 * frames)
			left := frames
			for range 5 {
				if most := ask(left); most > 0 {
					left -= r.full(most)
				}
			}
			if r.wrong() {
				wrong++
			}
		}
		if (wrong > 0) != (name == "whole steps") {
			t.Errorf("%s: wrong for %d numbers of frames", name, wrong)
		}
	}
}
