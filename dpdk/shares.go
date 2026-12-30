//go:build linux && cgo && dpdk && (amd64 || arm64)

package dpdk

import "fmt"

// spare is how many frames a queue needs besides a full ring, or its depth where
// that is less.
//
// A driver fills its whole receive ring when the port starts, and some then want
// a new buffer before they hand out a full one: with none to spare, such a queue
// never receives anything. A transmit queue needs them because some drivers give
// frames back only when they are given a packet, and one whose frames are all in
// the ring has none to give.
const spare = 64

// shareFrames decides how many frames the region has and how many each hardware
// queue gets, the transmit rings first.
//
// Every queue gets a full ring and the spare: with less it can stop for good.
// Twice the depth is what it wants, one ring of frames with the hardware and one
// with the application.
//
// The frames of a receive queue may be sent on without a copy, and then more of
// them are away. A driver may keep a whole transmit ring of them until it is given
// another packet, so there have to be enough to fill every ring they are sent on
// and still receive that packet. The transmit queues are taken to be divided over
// the receive queues, as they are when each worker drives some of both.
//
// Without WithFrames every queue gets all of that, and no fewer than the equal share
// it had up to v0.1.17: programs work with that, also some that send the frames of
// one receive queue on more rings than assumed here. Where that takes more frames
// than this backend reserves, the receive queues get their old share first, and may
// not have enough to forward. Each count is then raised to a multiple of pageFrames.
//
// With WithFrames, what is left beyond the first need goes to the receive queues
// until they can forward, then to all until they have what they want, and then to
// all alike.
func shareFrames(cfg config, rings int) (frames int, counts []int, err error) {
	txRings, rx := cfg.txQueues*rings, cfg.rxQueues
	txNeed := cfg.txDepth + min(cfg.txDepth, spare)
	rxNeed := cfg.rxDepth + min(cfg.rxDepth, spare)
	forward := rxNeed
	if rx > 0 {
		forward += rings * cfg.txDepth * ((cfg.txQueues + rx - 1) / rx)
	}
	txWant, rxWant := 2*cfg.txDepth, max(2*cfg.rxDepth, forward)
	need, want := txRings*txNeed+rx*rxNeed, 0
	old := func(int) int { return 0 }

	frames = cfg.frames
	if cfg.framesSet {
		// The caller chose the count; refuse one the queues cannot work in
		// rather than silently multiplying a bound they set -- the same
		// contract as mlx5's WithFrames.
		if frames < need {
			return 0, nil, fmt.Errorf("dpdk: %d frames is not enough for %d transmit rings of %d "+
				"and %d receive queues of %d; at least %d are needed: a frame for every place in "+
				"each ring, and up to %d more for each, or the ring's depth where that is less",
				frames, txRings, cfg.txDepth, rx, cfg.rxDepth, need, spare)
		}
	} else {
		before := framesBefore(cfg, rings)
		old = func(i int) int { return part(before, txRings+rx, i) }
		for i := range txRings + rx {
			want += max(old(i), pick(i < txRings, txWant, rxWant))
		}
		frames = min(want, maxFrames)
		if frames < need {
			return 0, nil, fmt.Errorf("dpdk: %d transmit rings of %d and %d receive queues of %d "+
				"need %d frames, more than the %d this backend reserves",
				txRings, cfg.txDepth, rx, cfg.rxDepth, need, maxFrames)
		}
	}

	counts = make([]int, txRings+rx)
	for i := range counts {
		counts[i] = rxNeed
		if i < txRings {
			counts[i] = txNeed
		}
	}
	left := frames - need
	// raise gives the queues that have fewer than this more frames, or as far on
	// the way there as there are frames for.
	raise := func(to func(i int) int) {
		missing := 0
		for i, n := range counts {
			missing += max(to(i)-n, 0)
		}
		if missing == 0 {
			return
		}
		give := min(left, missing)
		for i, n := range counts {
			more := max(to(i)-n, 0) * give / missing
			counts[i] += more
			left -= more
		}
	}
	raise(func(i int) int { return pick(i < txRings, 0, old(i)) })
	raise(func(i int) int { return pick(i < txRings, 0, forward) })
	raise(func(i int) int { return max(old(i), pick(i < txRings, txWant, rxWant)) })
	// The division is rarely exact, so the first queues take one frame more:
	// none is left at the end belonging to nobody.
	for i := range counts {
		counts[i] += part(left, len(counts), i)
	}
	if !cfg.framesSet {
		frames, counts = byPages(frames, counts)
	}
	return frames, counts, nil
}

// pageFrames is how many spread frames come to whole pages, whatever their size: the
// stride is strideGap more than a power of two from 512 on.
const pageFrames = pageSize / strideGap

// byPages raises each count to a multiple of pageFrames, so that every queue's frames
// begin on a page: see apart. It leaves them where that takes more than maxFrames.
func byPages(frames int, counts []int) (int, []int) {
	total, up := 0, make([]int, len(counts))
	for i, n := range counts {
		up[i] = (n + pageFrames - 1) / pageFrames * pageFrames
		total += up[i]
	}
	if total > maxFrames {
		return frames, counts
	}
	return total, up
}

// framesBefore is how many frames a device had without WithFrames up to v0.1.17,
// shared out equally, or 0 where it refused to open.
func framesBefore(cfg config, rings int) int {
	twice := 2 * (cfg.txQueues*rings*cfg.txDepth + cfg.rxQueues*cfg.rxDepth)
	if cfg.frames >= twice {
		return cfg.frames
	}
	if n := nextPow2(twice); n <= maxFrames {
		return n
	}
	return 0
}

// part is what the ith of so many gets of n, shared out equally.
func part(n, of, i int) int {
	if i < n%of {
		return n/of + 1
	}
	return n / of
}

func pick(tx bool, a, b int) int {
	if tx {
		return a
	}
	return b
}
