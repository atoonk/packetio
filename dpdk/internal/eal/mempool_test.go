//go:build linux && cgo && dpdk && (amd64 || arm64)

package eal

import (
	"os"
	"runtime"
	"strings"
	"testing"

	"github.com/atoonk/packetio/dpdk/internal/mbuf"
)

func start(t *testing.T) {
	t.Helper()
	if os.Geteuid() != 0 {
		t.Skip("needs root: it starts DPDK's environment")
	}
	if err := Init(Args{NoHuge: true, Memory: 256}); err != nil {
		t.Skipf("no DPDK environment: %v", err)
	}
}

func layoutOf(size, gap int) mbuf.Layout {
	return mbuf.Layout{FrameSize: size, Stride: size + gap, ObjHeader: Headers().ObjHeader,
		MbufSize: mbuf.Size, Headroom: mbuf.Headroom}
}

// gaps are the distances beyond the frame size a pool is built with here: arm64
// keeps the plain layout.
func gaps() []int {
	if runtime.GOARCH != "amd64" {
		return []int{0}
	}
	return []int{0, 64}
}

// Every pool of a region, at every frame size and with uneven shares, has its
// objects exactly one stride apart, whether or not they cross pages, and gives
// drivers the room of the frame size alone.
func TestMempoolIsLaidOutAsAsked(t *testing.T) {
	start(t)
	for _, size := range []int{512, 1024, 2048, 4096, 8192, 16384, 65536} {
		for _, gap := range gaps() {
			l := layoutOf(size, gap)
			shares := []int{67, 66, 1, 66}
			total := 0
			for _, n := range shares {
				total += n
			}
			r, err := ReserveRegion("pio_test_region", total*l.Stride, l.FrameSize, -1)
			if err != nil {
				t.Fatalf("%d+%d: %v", size, gap, err)
			}
			first := 0
			var pools []*Mempool
			for i, n := range shares {
				m, err := NewMempool("piotest"+string(rune('a'+i)), r, l, first, n, 128, -1)
				if err != nil {
					t.Fatalf("%d+%d, frames %d to %d: %v", size, gap, first, first+n-1, err)
				}
				pools = append(pools, m)
				if m.Returned.Len() != 0 || m.Supply.Len() != 0 {
					t.Errorf("%d+%d: a new pool's rings are not empty", size, gap)
				}
				first += n
			}
			// Not through Check: by hand, from the region.
			for f := 0; f < total; f++ {
				at := l.MbufOffset(f * l.Stride)
				if got, want := mbuf.BufAddr(r.Bytes, at), r.VA+uint64(l.BufferOffset(f*l.Stride)); got != want {
					t.Fatalf("%d+%d: frame %d has its buffer at %#x, want %#x", size, gap, f, got, want)
				}
				if got, want := int(mbuf.BufLen(r.Bytes, at)), size-l.ObjHeader-l.MbufSize; got != want {
					t.Fatalf("%d+%d: frame %d has %d bytes of buffer, want %d", size, gap, f, got, want)
				}
			}
			for _, m := range pools {
				m.Free()
			}
			if err := r.Free(); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// Check has to refuse a pool that is not what the arithmetic expects. A pool
// built one way and used another crashes on the first packet or, worse, does not.
func TestCheckRefusesAWrongPool(t *testing.T) {
	start(t)
	const frames = 200
	for _, gap := range gaps() {
		l := layoutOf(4096, gap)
		for _, c := range []struct {
			name, want string
			breakIt    func(m *Mempool, r *Region)
		}{
			{"nothing", "", func(*Mempool, *Region) {}},
			{"another stride", "mempool object", func(m *Mempool, _ *Region) { m.layout.Stride ^= 64 }},
			{"the pool starts elsewhere", "the mbuf is at", func(m *Mempool, _ *Region) { m.first = 1 }},
			{"fewer frames", "holds", func(m *Mempool, _ *Region) { m.frames-- }},
			{"more room than the driver was told of", "length", func(m *Mempool, _ *Region) { m.layout.FrameSize -= 64 }},
			{"the last buffer's address", "the buffer is at", func(_ *Mempool, r *Region) {
				at := l.MbufOffset((frames - 1) * l.Stride)
				mbuf.SetBuffer(r.Bytes, at, mbuf.BufAddr(r.Bytes, at)+64, mbuf.BufIOVA(r.Bytes, at), uint16(l.BufferLen()))
			}},
			{"the first buffer's address for the NIC", "the NIC's address", func(_ *Mempool, r *Region) {
				at := l.MbufOffset(0)
				mbuf.SetBuffer(r.Bytes, at, mbuf.BufAddr(r.Bytes, at), mbuf.BufIOVA(r.Bytes, at)+4096, uint16(l.BufferLen()))
			}},
			{"the last buffer's address for the NIC", "the NIC's address", func(_ *Mempool, r *Region) {
				at := l.MbufOffset((frames - 1) * l.Stride)
				mbuf.SetBuffer(r.Bytes, at, mbuf.BufAddr(r.Bytes, at), mbuf.BufIOVA(r.Bytes, at)+64, uint16(l.BufferLen()))
			}},
			{"a middle buffer's address for the NIC", "the NIC's address", func(_ *Mempool, r *Region) {
				at := l.MbufOffset(101 * l.Stride)
				mbuf.SetBuffer(r.Bytes, at, mbuf.BufAddr(r.Bytes, at), mbuf.BufIOVA(r.Bytes, at)+64, uint16(l.BufferLen()))
			}},
		} {
			r, err := ReserveRegion("pio_test_region", (frames+1)*l.Stride, l.FrameSize, -1)
			if err != nil {
				t.Fatal(err)
			}
			m, err := NewMempool("piotest", r, l, 0, frames, 256, -1)
			if err != nil {
				t.Fatal(err)
			}
			c.breakIt(m, r)
			err = m.Check()
			switch {
			case c.want == "" && err != nil:
				t.Errorf("gap %d: refused a good pool: %v", gap, err)
			case c.want != "" && err == nil:
				t.Errorf("gap %d, %s: accepted", gap, c.name)
			case c.want != "" && !strings.Contains(err.Error(), c.want):
				t.Errorf("gap %d, %s: refused for another reason: %v", gap, c.name, err)
			}
			m.Free()
			r.Free()
		}

		// And a pool that comes out wrong is not handed over in the first place.
		r, err := ReserveRegion("pio_test_region", frames*l.Stride, l.FrameSize, -1)
		if err != nil {
			t.Fatal(err)
		}
		wrong := l
		wrong.ObjHeader += 64
		if m, err := NewMempool("piotest", r, wrong, 0, frames, 256, -1); err == nil {
			t.Errorf("gap %d: built a pool whose object header is not the one expected", gap)
			m.Free()
		}
		r.Free()
	}
}
