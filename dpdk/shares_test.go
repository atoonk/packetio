//go:build linux && cgo && dpdk && (amd64 || arm64)

package dpdk

import (
	"strings"
	"testing"
)

func TestShareFrames(t *testing.T) {
	for _, c := range []struct {
		name                         string
		tx, rx                       int
		txDepth, rxDepth, withFrames int
		frames, txGets, rxGets       int
	}{
		{"the defaults", 1, 1, 1024, 1024, 0, 4096, 2048, 2048},
		{"equal depths share equally", 3, 1, 1024, 1024, 0, 8192, 2048, 2048},
		{"a deep receive queue", 7, 1, 256, 4096, 0, 16384, 1088, 8768},
		{"a deep transmit queue", 1, 7, 4096, 256, 0, 16384, 8768, 1088},
		{"only transmit", 4, 0, 1024, 1024, 0, 8192, 2048, 0},
		{"only receive", 0, 4, 1024, 1024, 0, 8192, 0, 2048},
		{"just enough", 1, 1, 1024, 1024, 2112, 2112, 1024, 1088},
		{"half way", 1, 1, 1024, 1024, 3104, 3104, 1536, 1568},
		{"plenty", 1, 1, 1024, 1024, 8192, 8192, 4096, 4096},
		{"a shallow receive queue", 1, 1, 32, 32, 96, 96, 32, 64},
	} {
		cfg := defaults()
		cfg.txQueues, cfg.rxQueues, cfg.txDepth, cfg.rxDepth = c.tx, c.rx, c.txDepth, c.rxDepth
		if c.withFrames > 0 {
			WithFrames(c.withFrames)(&cfg)
		}
		frames, counts, err := shareFrames(cfg, c.tx)
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if frames != c.frames || len(counts) != c.tx+c.rx {
			t.Errorf("%s: %d frames for %d queues, want %d", c.name, frames, len(counts), c.frames)
		}
		for i, n := range counts {
			want := c.txGets
			if i >= c.tx {
				want = c.rxGets
			}
			if n != want {
				t.Errorf("%s: queue %d gets %d frames, want %d", c.name, i, n, want)
			}
		}
	}
}

// Whatever is asked for, every frame has an owner and every queue what it needs.
func TestShareFramesAlwaysAddsUp(t *testing.T) {
	for _, txRings := range []int{0, 1, 3, 4} {
		for _, rx := range []int{0, 1, 2, 5} {
			if txRings+rx == 0 {
				continue
			}
			for _, txDepth := range []int{1, 64, 4096} {
				for _, rxDepth := range []int{1, 32, 64, 1024} {
					need := txRings*txDepth + rx*(rxDepth+min(rxDepth, 64))
					for _, frames := range []int{0, need, need + 1, need + 77, 2*need + 3, 1 << 16} {
						cfg := defaults()
						cfg.rxQueues, cfg.txDepth, cfg.rxDepth = rx, txDepth, rxDepth
						if frames > 0 {
							WithFrames(frames)(&cfg)
						}
						total, counts, err := shareFrames(cfg, txRings)
						if err != nil {
							t.Fatal(err)
						}
						sum := 0
						for i, n := range counts {
							sum += n
							if i < txRings && n < txDepth || i >= txRings && n < rxDepth+min(rxDepth, 64) {
								t.Errorf("%d+%d queues of %d and %d, %d frames: queue %d gets %d",
									txRings, rx, txDepth, rxDepth, total, i, n)
							}
						}
						if sum != total || frames > 0 && total != frames {
							t.Errorf("%d+%d queues of %d and %d: gave out %d of %d frames, asked for %d",
								txRings, rx, txDepth, rxDepth, sum, total, frames)
						}
					}
				}
			}
		}
	}
}

func TestShareFramesRefusesTooFew(t *testing.T) {
	cfg := defaults()
	cfg.rxQueues, cfg.txDepth, cfg.rxDepth = 2, 1024, 256
	WithFrames(1663)(&cfg)
	if _, _, err := shareFrames(cfg, 1); err == nil || !strings.Contains(err.Error(), "at least 1664 ") {
		t.Errorf("one frame too few: %v", err)
	}
	cfg = defaults()
	cfg.rxQueues, cfg.rxDepth = 64, 1<<15
	if _, _, err := shareFrames(cfg, 1); err == nil {
		t.Error("more frames than the backend reserves, and no error")
	}
}
