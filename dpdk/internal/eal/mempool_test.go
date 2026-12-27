//go:build linux && cgo && dpdk && (amd64 || arm64)

package eal

import (
	"bytes"
	"math/rand"
	"os"
	"runtime"
	"slices"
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

// The driver gets buffers from the real mempool in the order Go posted them,
// each as mbuf.ResetRx leaves it whatever was in it, all or none, and gives them
// back in order. Nothing else in the mbuf may change.
func TestMempoolHandsOutCleanMbufs(t *testing.T) {
	start(t)
	const frames, ring = 40, 64
	l := layoutOf(4096, gaps()[len(gaps())-1])
	r, err := ReserveRegion("pio_test_region", frames*l.Stride, l.FrameSize, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Free()
	m, err := NewMempool("piotest", r, l, 0, frames, ring, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Free()
	rnd := rand.New(rand.NewSource(1))
	for round := 0; round < 200; round++ { // the rings wrap many times
		n := 1 + rnd.Intn(frames)
		var vas []uint64
		want := map[uint64][]byte{}
		for _, f := range rnd.Perm(frames)[:n] {
			at := l.MbufOffset(f * l.Stride)
			rnd.Read(r.Bytes[at+16 : at+mbuf.Size])
			w := bytes.Clone(r.Bytes[at : at+mbuf.Size])
			mbuf.ResetRx(w, 0, mbuf.Headroom, m.VA)
			vas = append(vas, r.VA+uint64(at))
			want[r.VA+uint64(at)] = w
		}
		m.Supply.Push(vas)
		if _, ok := m.Take(n + 1); ok || m.Supply.Len() != n {
			t.Fatalf("round %d: %d buffers from %d, %d left", round, n+1, n, m.Supply.Len())
		}
		k := rnd.Intn(n)
		var got []uint64
		for _, part := range []int{k, n - k} {
			if part == 0 {
				continue
			}
			p, ok := m.Take(part)
			if !ok {
				t.Fatalf("round %d: could not take %d", round, part)
			}
			got = append(got, p...)
		}
		if !slices.Equal(got, vas) || m.Supply.Len() != 0 {
			t.Fatalf("round %d: other buffers than were posted", round)
		}
		for _, va := range vas {
			at := va - r.VA
			if !bytes.Equal(r.Bytes[at:at+mbuf.Size], want[va]) {
				t.Fatalf("round %d: an mbuf is\n% x, want\n% x", round, r.Bytes[at:at+mbuf.Size], want[va])
			}
		}
		if !m.Give(got) || !slices.Equal(m.Returned.Pop(ring, nil), got) {
			t.Fatalf("round %d: did not come back as given", round)
		}
	}
	// More than fit: what fits stays, and the rest is counted.
	one := make([]uint64, 50)
	for i := range one {
		one[i] = r.VA + uint64(l.MbufOffset(0)) + uint64(i)
	}
	if !m.Give(one) || m.Give(one) || m.Returned.Len() != ring || m.Drops() != 36 {
		t.Errorf("%d in the ring, %d dropped", m.Returned.Len(), m.Drops())
	}
	if got := m.Returned.Pop(ring, nil); !slices.Equal(got, append(slices.Clone(one), one[:14]...)) {
		t.Error("the ones that fitted are not the first")
	}
}
