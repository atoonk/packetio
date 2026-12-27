package queue

import (
	"fmt"
	"runtime"
	"testing"
	"time"
)

// The driver may be on another thread: virtio-user refills and frees there when it
// reconnects. Whoever sees an index must see the addresses behind it, and an address
// must not be written over before it was read. On most machines only the race detector
// notices when that is not so.
func TestRingBetweenTwoThreads(t *testing.T) {
	const total = 200000
	producers := map[string]func(r *Ring, next uint64, n int) int{
		"Push": func(r *Ring, next uint64, n int) int {
			addrs := make([]uint64, n)
			for i := range addrs {
				addrs[i] = next + uint64(i)
			}
			return r.Push(addrs)
		},
		"PushOne": func(r *Ring, next uint64, n int) int {
			if r.PushOne(next) {
				return 1
			}
			return 0
		},
		"back": func(r *Ring, next uint64, n int) int {
			n = min(n, r.Room())
			a, b := r.back(n)
			for i := range a {
				a[i] = next + uint64(i)
			}
			for i := range b {
				b[i] = next + uint64(len(a)+i)
			}
			r.add(n)
			return n
		},
	}
	consumers := map[string]func(r *Ring, dst []uint64, n int) []uint64{
		"Pop": func(r *Ring, dst []uint64, n int) []uint64 { return r.Pop(n, dst) },
		"PopBulk": func(r *Ring, dst []uint64, n int) []uint64 {
			if r.PopBulk(dst[:n], n) {
				return dst[:n]
			}
			return nil
		},
		"front": func(r *Ring, dst []uint64, n int) []uint64 {
			n = min(n, r.Len())
			a, b := r.front(n)
			dst = append(append(dst, a...), b...)
			r.drop(n)
			return dst
		},
	}
	for from, produce := range producers {
		for to, consume := range consumers {
			t.Run(from+" and "+to, func(t *testing.T) {
				r, err := NewRing(16)
				if err != nil {
					t.Fatal(err)
				}
				*r.head, *r.tail = 1<<32-100, 1<<32-100
				stop := time.Now().Add(20 * time.Second)
				done := make(chan error, 1)
				go func() {
					buf := make([]uint64, 0, 16)
					for next := uint64(0); next < total; {
						n := 1
						if left := total - next; left > 16 {
							n += int(next % 7)
						}
						entries := consume(r, buf, n)
						if len(entries) == 0 {
							runtime.Gosched()
						}
						for _, got := range entries {
							if got != next {
								done <- fmt.Errorf("got %d, want %d", got, next)
								return
							}
							next++
						}
						if time.Now().After(stop) {
							done <- fmt.Errorf("only %d in time", next)
							return
						}
					}
					done <- nil
				}()
				for next := uint64(0); next < total && time.Now().Before(stop); {
					n := produce(r, next, int(min(1+next%13, total-next)))
					if n == 0 {
						runtime.Gosched()
					}
					next += uint64(n)
				}
				if err := <-done; err != nil {
					t.Error(err)
				}
				if r.Len() != 0 {
					t.Errorf("%d are left", r.Len())
				}
			})
		}
	}
}
