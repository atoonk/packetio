package queue

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk/internal/mbuf"
)

// mlx5Rx receives as mlx5 does in DPDK 23.11: mlx5_rx_burst_vec with its replenish
// (mlx5_rxtx_vec.c), or with scalar mlx5_rx_burst, which takes its buffers one by one.
// arrive is the card.
//
// The vector one has two habits that matter here. It rounds what it is asked for down to a
// multiple of four, and the buffers it has with the card as well, so it gives nothing to a
// caller who wants fewer, nor out of the last three buffers. And it asks the supply
// for all the buffers that are missing but four, at once, and goes without if they are not
// all there.
type mlx5Rx struct {
	*fakePMD
	scalar bool
	elts   []uint64
	ci, pi int // buffers given to the card so far, and taken from it
	done   int // packets that the driver has not seen yet
	missed int
	bad    int // every so many packets one has an error, and its buffer is freed
}

const (
	mlx5PerLoop  = 4  // MLX5_VPMD_DESCS_PER_LOOP
	mlx5MaxBurst = 64 // MLX5_VPMD_RX_MAX_BURST
)

func startMlx5(f *fakePMD, depth int, scalar bool) *mlx5Rx {
	p := &mlx5Rx{fakePMD: f, scalar: scalar, elts: make([]uint64, depth), ci: depth}
	for i := range p.elts {
		if !f.getBulk(p.elts[i:], 1) {
			panic("too few buffers to start the port")
		}
	}
	return p
}

func (p *mlx5Rx) arrive(n int) {
	fits := min(n, p.ci-p.pi-p.done)
	p.done += fits
	p.missed += n - fits
}

func (p *mlx5Rx) replenish() {
	depth := len(p.elts)
	missing, at := depth-(p.ci-p.pi), p.ci%depth
	if missing < min(mlx5MaxBurst, (depth+mlx5PerLoop)/4) {
		return
	}
	n := min(missing-mlx5PerLoop, depth-at)
	if n < 0 || !p.getBulk(p.elts[at:], n) { // in C a negative number is a very large one
		p.noBuf++
		return
	}
	p.ci += n
}

// next is the buffer of the oldest packet. ok is false if the packet had an error.
func (p *mlx5Rx) next() (va uint64, ok bool) {
	va = p.elts[p.pi%len(p.elts)]
	p.pi++
	p.done--
	if p.bad > 0 && p.pi%p.bad == 0 {
		p.free(va)
		return 0, false
	}
	m := int(va - p.regionVA)
	mbuf.PrepareTx(p.region, m, mbuf.Pool(p.region, m), uint16(p.l.Headroom), 60)
	mbuf.SetOlFlags(p.region, m, 0)
	return va, true
}

func (p *mlx5Rx) RxBurst(out []uint64) int {
	got := 0
	for p.scalar && got < len(out) && p.done > 0 {
		at, buf := p.pi%len(p.elts), [1]uint64{}
		if !p.getBulk(buf[:], 1) {
			p.noBuf++
			break
		}
		if va, ok := p.next(); ok {
			out[got] = va
			got++
		}
		p.elts[at] = buf[0]
		p.ci++
	}
	for !p.scalar && got < len(out) {
		p.replenish()
		n := min(len(out)-got, mlx5MaxBurst) / mlx5PerLoop * mlx5PerLoop
		n = min(n, len(p.elts)-p.pi%len(p.elts), p.done, (p.ci-p.pi)/mlx5PerLoop*mlx5PerLoop)
		if n == 0 {
			break
		}
		for range n {
			if va, ok := p.next(); ok {
				out[got] = va
				got++
			}
		}
	}
	return got
}

// mlx5Queue is a receive queue of that driver, started.
func mlx5Queue(t *testing.T, build func(testing.TB, int) *rig, frames, depth int, scalar bool) (*Rx, *mlx5Rx) {
	r := build(t, frames)
	q := r.rxSupply(t, poolA, 0, frames, depth, 2048)
	q.Fill(frames)
	p := startMlx5(r.pmd, depth, scalar)
	q.cfg.PMD = p
	return q, p
}

// A few packets at a time, each batch recycled and filled at once. An early version asked
// the driver for no more packets than the last Fill had posted, and the vector receive then
// gave nothing any more once that was fewer than four.
func TestMlx5ReceivesFewPacketsAtATime(t *testing.T) {
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		for _, scalar := range []bool{false, true} {
			for _, depth := range []int{16, 64, 1024} {
				q, p := mlx5Queue(t, build, 2*depth, depth, scalar)
				rnd := rand.New(rand.NewSource(1))
				sent, got := 0, 0
				for range 50000 {
					n := max(0, rnd.Intn(7)-3)
					p.arrive(n)
					sent += n
					descs := q.Receive(64)
					got += len(descs)
					q.Recycle(descs)
					q.Fill(len(descs))
				}
				if got != sent || p.missed != 0 {
					t.Errorf("scalar %v, depth %d: %d of %d packets received, %d missed", scalar, depth, got, sent, p.missed)
				}
			}
		}
	})
}

// A program that keeps frames back does not stop the vector receive earlier than the other.
// Packets with errors come back unused, and the driver gets their buffers again.
func TestMlx5GoesOnWithFramesHeldBack(t *testing.T) {
	eachWay(t, func(t *testing.T, build func(testing.TB, int) *rig) {
		for _, depth := range []int{16, 32, 64, 256, 1024} {
			for _, frames := range []int{depth + min(depth, 64), 2 * depth} {
				for _, bad := range []int{0, 7} {
					name := fmt.Sprintf("depth %d, %d frames, bad %d", depth, frames, bad)
					q, p := mlx5Queue(t, build, frames, depth, false)
					p.bad = bad
					rnd := rand.New(rand.NewSource(int64(depth)))
					held, last := 0, 0
					for turn := range 3000 {
						p.arrive(rnd.Intn(2 * min(depth, 64)))
						descs := q.Receive(64)
						if len(descs) > 0 {
							last = turn
						}
						keep := min(frames-depth-held, len(descs))
						held += keep
						q.Recycle(descs[keep:])
						q.Fill(len(descs) - keep)
					}
					if held != frames-depth || last < 2900 {
						t.Errorf("%s: with %d frames held back nothing came after turn %d of 3000", name, held, last)
					}
				}
			}
		}
	})
}

// A program that kept so many frames that the ring ran empty has to give back enough for
// the vector receive to fill it again, in one piece. The other one goes on with the first.
func TestMlx5AfterRunningDry(t *testing.T) {
	const depth, frames = 64, 128
	for _, scalar := range []bool{true, false} {
		q, p := mlx5Queue(t, newRig, frames, depth, scalar)
		var held []packetio.Desc
		for range 100 {
			p.arrive(8)
			held = append(held, q.Receive(64)...)
		}
		back := 0
		for len(held) > 0 {
			q.Recycle(held[:1])
			q.Fill(1)
			held, back = held[1:], back+1
			got := len(q.Receive(64)) // the vector one only asks for buffers here
			p.arrive(1)
			if got+len(q.Receive(64)) > 0 {
				break
			}
		}
		t.Logf("scalar %v: goes on after %d of %d frames came back", scalar, back, frames)
		if scalar && back != 1 || !scalar && (back == 1 || back > depth) {
			t.Errorf("scalar %v: goes on after %d of %d frames came back", scalar, back, frames)
		}
	}
}

// Below a depth of 16 the vector receive does not work as its authors meant: with 4 or fewer
// it never asks for buffers. Open has the driver use the other one there.
func TestMlx5NeedsARingOfSixteen(t *testing.T) {
	for depth, goesOn := range map[int]bool{2: false, 4: false, 16: true, 32: true} {
		q, p := mlx5Queue(t, newRig, 2*depth, depth, false)
		got := 0
		for range 100 {
			p.arrive(1)
			descs := q.Receive(64)
			got += len(descs)
			q.Recycle(descs)
			q.Fill(len(descs))
		}
		if (got == 100) != goesOn || !goesOn && got > depth {
			t.Errorf("depth %d: %d of 100 packets received", depth, got)
		}
	}
}
