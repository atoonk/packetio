//go:build linux && cgo && dpdk && (amd64 || arm64)

package dpdk

import (
	"math/rand"
	"strings"
	"testing"
)

func TestShareFrames(t *testing.T) {
	for _, c := range []struct {
		name                         string
		tx, rings, rx                int
		txDepth, rxDepth, withFrames int
		frames, txGets, rxGets       int
	}{
		{"the defaults", 1, 1, 1, 1024, 1024, 0, 4160, 2048, 2112},
		{"a queue of each per worker", 16, 1, 16, 1024, 1024, 0, 66560, 2048, 2112},
		{"a shallow receive queue beside another", 1, 1, 2, 1024, 256, 0, 4864, 2048, 1408},
		{"one receive queue for four", 4, 1, 1, 1024, 1024, 0, 18496, 3328, 5184},
		{"four rings behind each", 2, 4, 2, 1024, 1024, 0, 36992, 3328, 5184},
		{"a deep receive queue", 1, 1, 1, 256, 4096, 0, 16384, 8192, 8192},
		{"only transmit", 4, 1, 0, 1024, 1024, 0, 8192, 2048, 0},
		{"only receive", 0, 1, 4, 1024, 1024, 0, 8192, 0, 2048},
		{"few in all", 1, 1, 1, 32, 32, 0, 4096, 2048, 2048},
		{"eight shallow receive queues", 1, 1, 8, 1024, 256, 0, 12800, 2048, 1344},
		{"just enough", 1, 1, 1, 1024, 1024, 2176, 2176, 1088, 1088},
		{"half way to forwarding", 1, 1, 1, 1024, 1024, 2688, 2688, 1088, 1600},
		{"enough to forward", 1, 1, 1, 1024, 1024, 3200, 3200, 1088, 2112},
		{"a small count and a shallow receive queue", 1, 1, 1, 1024, 128, 2048, 2048, 1088, 960},
		// What the documentation of WithFrames says for two queues fed by each
		// receive queue: 8320 is what these get without it, and 1024 is missing.
		{"each feeds both", 2, 1, 2, 1024, 1024, 8320 + 4*1024, 12416, 3072, 1024 + 64 + 2*1024},
		{"plenty", 1, 1, 1, 1024, 1024, 8256, 8256, 4096, 4160},
	} {
		cfg := defaults()
		cfg.txQueues, cfg.rxQueues, cfg.txDepth, cfg.rxDepth = c.tx, c.rx, c.txDepth, c.rxDepth
		if c.withFrames > 0 {
			WithFrames(c.withFrames)(&cfg)
		}
		frames, counts, err := shareFrames(cfg, c.rings)
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if frames != c.frames || len(counts) != c.tx*c.rings+c.rx {
			t.Errorf("%s: %d frames for %d queues, want %d", c.name, frames, len(counts), c.frames)
		}
		for i, n := range counts {
			want := c.txGets
			if i >= c.tx*c.rings {
				want = c.rxGets
			}
			if n != want {
				t.Errorf("%s: queue %d gets %d frames, want %d", c.name, i, n, want)
			}
		}
	}
}

// Whatever is asked for, every frame has an owner and every queue what it cannot
// work without. A receive queue can fill the rings it feeds and go on receiving,
// always without WithFrames and as soon as the count allows it with.
func TestShareFramesKeepsItsPromises(t *testing.T) {
	rnd := rand.New(rand.NewSource(1))
	forwards, falls := 0, 0
	for i := 0; i < 20000; i++ {
		tx, rings, rx := rnd.Intn(9), 1+rnd.Intn(4), rnd.Intn(9)
		if tx+rx == 0 {
			continue
		}
		cfg := defaults()
		cfg.txQueues, cfg.rxQueues = tx, rx
		cfg.txDepth, cfg.rxDepth = 1<<rnd.Intn(13), 1<<rnd.Intn(13)
		txNeed, rxNeed := cfg.txDepth+min(64, cfg.txDepth), cfg.rxDepth+min(64, cfg.rxDepth)
		need, forward := tx*rings*txNeed+rx*rxNeed, 0
		if rx > 0 {
			fed := tx / rx
			if tx%rx > 0 {
				fed++
			}
			forward = rxNeed + fed*rings*cfg.txDepth
		}
		enough := tx*rings*txNeed + rx*forward
		if i%4 > 0 {
			WithFrames(need + []int{0, 1, 77, enough - need, rnd.Intn(enough), rnd.Intn(4 * enough)}[rnd.Intn(6)])(&cfg)
		}
		frames, counts, err := shareFrames(cfg, rings)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.framesSet && frames != cfg.frames || !cfg.framesSet && frames < 4096 {
			t.Fatalf("%d frames, asked for %d", frames, cfg.frames)
		}
		sum := 0
		for j, n := range counts {
			sum += n
			least, promised := txNeed, 2*cfg.txDepth
			if j >= tx*rings {
				least, promised = rxNeed, max(2*cfg.rxDepth, forward)
				if frames >= enough {
					least = forward
					forwards++
				} else {
					falls++
				}
			}
			if !cfg.framesSet {
				least = promised
			}
			if !cfg.framesSet && n%64 != 0 {
				t.Fatalf("queue %d gets %d frames, which do not fill whole pages", j, n)
			}
			if n < least {
				t.Fatalf("%d x %d rings of %d and %d queues of %d, %d frames: queue %d gets %d, and needs %d",
					tx, rings, cfg.txDepth, rx, cfg.rxDepth, frames, j, n, least)
			}
		}
		if sum != frames {
			t.Fatalf("gave out %d of %d frames", sum, frames)
		}
	}
	if forwards == 0 || falls == 0 {
		t.Errorf("%d queues could forward and %d could not: both have to be tried", forwards, falls)
	}
}

// Without WithFrames no queue gets fewer frames than it had in v0.1.17, whatever the
// device looks like. before is written out here as that version calculated it.
func TestNoShareFallsBelowV0117(t *testing.T) {
	before := func(tx, rings, rx, txDepth, rxDepth int) int {
		n, need := 4096, tx*rings*txDepth+rx*rxDepth
		if n < 2*need {
			for n = 1; n < 2*need; n *= 2 {
			}
		}
		return n
	}
	depths := []int{1, 32, 64, 100, 256, 1000, 1024, 4096, 32768}
	compared, full := 0, 0
	for _, tx := range []int{0, 1, 2, 3, 5, 8, 16, 31, 64} {
		for _, rings := range []int{1, 2, 3, 4, 8, 16} {
			for _, rx := range []int{0, 1, 2, 3, 5, 8, 16, 33, 64} {
				for _, txDepth := range depths {
					for _, rxDepth := range depths {
						queues, total := tx*rings+rx, before(tx, rings, rx, txDepth, rxDepth)
						if queues == 0 || total > maxFrames {
							continue // it did not open
						}
						cfg := defaults()
						cfg.txQueues, cfg.rxQueues, cfg.txDepth, cfg.rxDepth = tx, rx, txDepth, rxDepth
						frames, counts, err := shareFrames(cfg, rings)
						if err != nil {
							t.Fatalf("%d x %d rings of %d and %d queues of %d opened before: %v", tx, rings, txDepth, rx, rxDepth, err)
						}
						if frames < total {
							t.Fatalf("%d x %d rings of %d and %d queues of %d: %d frames, and %d before",
								tx, rings, txDepth, rx, rxDepth, frames, total)
						}
						compared++
						sum := 0
						for i, n := range counts {
							sum += n
							had := total / queues
							if i < total%queues {
								had++
							}
							if n >= had {
								continue
							}
							// Only with all the frames there are can a queue have fewer,
							// a receive queue only if what the others need leaves no more.
							full++
							least := tx*rings*(txDepth+min(txDepth, 64)) + rx*max(rxDepth+min(rxDepth, 64), total/queues+1)
							if frames != maxFrames || i >= tx*rings && least <= maxFrames {
								t.Fatalf("%d x %d rings of %d and %d queues of %d: queue %d gets %d, and had %d",
									tx, rings, txDepth, rx, rxDepth, i, n, had)
							}
						}
						if sum != frames {
							t.Fatalf("gave out %d of %d frames", sum, frames)
						}
					}
				}
			}
		}
	}
	if compared < 10000 || full == 0 {
		t.Errorf("%d devices compared, %d queues with fewer at the most frames there are", compared, full)
	}
}

// At the most frames a device can have it opens, as it did, and says so in its
// number of frames, but the receive queues may be unable to forward.
func TestShareFramesAtTheCeiling(t *testing.T) {
	for _, rings := range []int{8, 16} {
		cfg := defaults()
		cfg.rxQueues, cfg.txDepth, cfg.rxDepth = 64, 4096, 256
		frames, counts, err := shareFrames(cfg, rings)
		if err != nil || frames != maxFrames {
			t.Fatalf("%d rings: %d frames, %v", rings, frames, err)
		}
		for i, n := range counts {
			if least := pick(i < rings, 4096+64, 256+64); n < least {
				t.Errorf("%d rings: queue %d gets %d frames, and needs %d to work at all", rings, i, n, least)
			}
		}
		if forward := 256 + 64 + rings*4096; counts[rings] >= forward {
			t.Errorf("%d rings: %d frames are enough to forward, so this tests nothing", rings, counts[rings])
		}
	}
}

func TestShareFramesRefusesTooFew(t *testing.T) {
	cfg := defaults()
	cfg.rxQueues, cfg.txDepth, cfg.rxDepth = 2, 1024, 256
	WithFrames(1727)(&cfg)
	if _, _, err := shareFrames(cfg, 1); err == nil || !strings.Contains(err.Error(), "at least 1728 ") {
		t.Errorf("one frame too few: %v", err)
	}
	cfg = defaults()
	cfg.rxQueues, cfg.rxDepth = 64, 1<<15
	if _, _, err := shareFrames(cfg, 1); err == nil {
		t.Error("more frames than the backend reserves, and no error")
	}
	// What all would like is too much here, and what they need is not.
	cfg = defaults()
	cfg.txQueues, cfg.rxQueues, cfg.txDepth, cfg.rxDepth = 24, 1, 1<<15, 1<<15
	if frames, _, err := shareFrames(cfg, 1); err != nil || frames != maxFrames {
		t.Errorf("%d frames, %v", frames, err)
	}
}
