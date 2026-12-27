//go:build linux && cgo && dpdk && (amd64 || arm64)

package queue

import (
	"errors"
	"math"
	"math/rand"
	"testing"
	"unsafe"

	"github.com/atoonk/packetio"
)

// A callback does anything at any depth. Every frame is in one place always.
func TestSendFuncWithAnyCallback(t *testing.T) {
	stats := map[string]int{}
	for round := 0; round < 1500; round++ {
		rnd := rand.New(rand.NewSource(int64(round)))
		frames, depth := 20+rnd.Intn(60), []int{1, 2, 8, 16, 32}[rnd.Intn(5)]
		r := newRigC(t, frames)
		r.pmd.watch = true
		r.pmd.compThresh = []int{0, 1, 8}[rnd.Intn(3)]
		q := r.tx(t, poolA, 0, frames, depth)
		mine := map[uint64]packetio.Desc{} // frames the caller has
		build := map[uint64]bool{}         // frames in a callback's batch
		inDriver := func() map[uint64]bool {
			m := map[uint64]bool{}
			for _, va := range r.pmd.holding {
				m[q.frameOf(va-r.regionVA)] = true
			}
			return m
		}
		var pkts, byts uint64
		check := func(where string) {
			seen := map[uint64]string{}
			put := func(f uint64, w string) {
				if o := seen[f]; o != "" {
					t.Fatalf("round %d %s: frame %d is %s and %s", round, where, f, o, w)
				}
				seen[f] = w
			}
			for _, f := range q.pool.Top(q.pool.Len()) {
				put(f, "free")
			}
			for f := range mine {
				put(f, "mine")
			}
			for f := range build {
				put(f, "building")
			}
			for f := range inDriver() {
				put(f, "driver")
			}
			n := q.cfg.Returned.Len()
			for i := 0; i < n; i++ {
				put(q.frameOf(q.cfg.Returned.buf[(*q.cfg.Returned.head+uint32(i))&q.cfg.Returned.mask]-r.regionVA), "returned")
			}
			if where == "end" && len(seen) != frames {
				t.Fatalf("round %d: %d of %d frames", round, len(seen), frames)
			}
			if q.NumInFlight() != len(r.pmd.holding)+n || q.Stats.Packets.Load() != pkts || q.Stats.Bytes.Load() != byts ||
				q.Stats.Completed.Load()+uint64(q.NumInFlight()) != pkts || q.PoolRejected() != 0 || r.pmd.fault != nil || q.Dead() != nil {
				t.Fatalf("round %d %s: inflight %d hold %d ret %d pkts %d/%d %v %v", round, where, q.NumInFlight(), len(r.pmd.holding), n, q.Stats.Packets.Load(), pkts, r.pmd.fault, q.Dead())
			}
		}
		var act func(level int)
		send := func(level int) {
			n := rnd.Intn(depth + 3)
			var fs, ls []uint64
			endAt, end := -1, 0
			if rnd.Intn(3) == 0 {
				endAt, end = rnd.Intn(depth+1), []int{0, -1, math.MinInt64, math.MaxInt64, q.l.MaxPacket() + 1}[rnd.Intn(5)]
			}
			got, err := q.SendFunc(n, func(i int, b []byte) int {
				if i != len(fs) || len(b) != q.l.MaxPacket() || cap(b) != len(b) {
					t.Fatal("callback arguments")
				}
				f := q.frameOf(uint64(uintptr(unsafe.Pointer(&b[0])) - uintptr(unsafe.Pointer(&r.region[0]))))
				build[f] = true
				fs = append(fs, f)
				if level < 3 && rnd.Intn(3) == 0 {
					act(level + 1)
				}
				if i == endAt {
					return end
				}
				l := 1 + rnd.Intn(len(b))
				if rnd.Intn(10) == 0 {
					l = len(b)
				}
				b[0], b[l-1] = byte(level), byte(i)
				ls = append(ls, uint64(l))
				return l
			})
			if (err != nil) != (endAt >= 0 && end != 0 && len(fs) == endAt+1) || err != nil && (got != 0 || !errors.Is(err, packetio.ErrBadLength)) {
				t.Fatalf("round %d: %d %v", round, got, err)
			}
			for _, f := range fs {
				delete(build, f)
			}
			for _, l := range ls[:got] {
				pkts++
				byts += l
			}
			stats["sent"] += got
			if level > 0 {
				stats["nested"] += got
			}
		}
		act = func(level int) {
			r.pmd.accept, r.pmd.refuse = rnd.Intn(12), rnd.Intn(8) == 0
			switch rnd.Intn(7) {
			case 0:
				for _, d := range q.Alloc(rnd.Intn(6)) {
					mine[q.frameOf(d.Addr)] = d
				}
			case 1:
				for f, d := range mine {
					q.Free([]packetio.Desc{d})
					delete(mine, f)
					break
				}
			case 2:
				var ds []packetio.Desc
				for _, d := range mine {
					d.Len = 60
					if ds = append(ds, d); len(ds) == 3 {
						break
					}
				}
				k := q.Transmit(ds)
				for _, d := range ds[:k] {
					delete(mine, q.frameOf(d.Addr))
					pkts++
					byts += 60
				}
				stats["tx"] += k
			case 3:
				q.Complete(rnd.Intn(9))
			case 4:
				out, _ := q.Reclaim(rnd.Intn(9), nil)
				for _, d := range out {
					mine[q.frameOf(d.Addr)] = d
				}
				stats["reclaimed"] += len(out)
			default:
				send(level)
			}
		}
		for i := 0; i < 60; i++ {
			act(0)
			check("step")
		}
		check("end")
		if len(build) != 0 {
			t.Fatal("left over")
		}
	}
	for _, what := range []string{"sent", "nested", "tx", "reclaimed"} {
		if stats[what] == 0 {
			t.Errorf("no frame was %s", what)
		}
	}
}

// A callback that panics must not break the next call.
func TestSendFuncAfterAPanic(t *testing.T) {
	r := newRigC(t, 32)
	q := r.tx(t, poolA, 0, 32, 8)
	func() {
		defer func() { recover() }()
		q.SendFunc(4, func(i int, _ []byte) int { panic("x") })
	}()
	n, err := q.SendFunc(8, func(int, []byte) int { return 60 })
	if n != 8 || err != nil {
		t.Errorf("sent %d, %v", n, err)
	}
}
