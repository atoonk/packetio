//go:build linux && cgo && dpdk && (amd64 || arm64)

package dpdk

import "fmt"

// rxSpare is how many buffers a receive queue needs besides a full ring, or its
// depth where that is less. A driver fills its whole ring when the port starts,
// and some then want a new buffer before they hand out a full one: with none to
// spare, such a queue never receives anything. Drivers ask for them one by one
// or 32 at a time.
const rxSpare = 64

// shareFrames decides how many frames the region has and how many each hardware
// queue gets, the transmit rings first.
//
// Twice the depth is what a queue wants: one ring of frames with the hardware
// and one with the application. Without WithFrames every queue gets that, and an
// equal share of what is left. With it every queue gets what it cannot do
// without, then as much towards twice its depth as there is, and then a share of
// what is left.
func shareFrames(cfg config, txRings int) (frames int, counts []int, err error) {
	queues := txRings + cfg.rxQueues
	txNeed, rxNeed := cfg.txDepth, cfg.rxDepth+min(cfg.rxDepth, rxSpare)
	need := txRings*txNeed + cfg.rxQueues*rxNeed
	want := 2 * (txRings*cfg.txDepth + cfg.rxQueues*cfg.rxDepth)

	frames = cfg.frames
	if cfg.framesSet {
		// The caller chose the count; refuse one the queues cannot work in
		// rather than silently multiplying a bound they set -- the same
		// contract as mlx5's WithFrames.
		if frames < need {
			return 0, nil, fmt.Errorf("dpdk: %d frames is not enough for %d transmit rings of %d "+
				"and %d receive queues of %d; at least %d are needed: a frame for every place in "+
				"each ring, and %d more for each receive queue to take new buffers from",
				frames, txRings, cfg.txDepth, cfg.rxQueues, cfg.rxDepth, need, rxNeed-cfg.rxDepth)
		}
	} else if frames < want {
		frames = nextPow2(want)
	}
	if frames > maxFrames {
		return 0, nil, fmt.Errorf("dpdk: %d transmit rings of %d and %d receive queues of %d "+
			"need %d frames, more than this backend reserves",
			txRings, cfg.txDepth, cfg.rxQueues, cfg.rxDepth, want)
	}

	// How much of the way from need to want there are frames for.
	extra, missing := min(frames, want)-need, want-need
	counts = make([]int, queues)
	left := frames
	for i := range counts {
		n, full := txNeed, 2*cfg.txDepth
		if i >= txRings {
			n, full = rxNeed, 2*cfg.rxDepth
		}
		if missing > 0 {
			n += (full - n) * extra / missing
		}
		counts[i] = n
		left -= n
	}
	// The division is rarely exact, so the first queues take one frame more:
	// none is left at the end belonging to nobody.
	for i := range counts {
		counts[i] += left / queues
		if i < left%queues {
			counts[i]++
		}
	}
	return frames, counts, nil
}
