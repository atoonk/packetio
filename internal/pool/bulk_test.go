package pool

import (
	"math/rand"
	"slices"
	"testing"

	"github.com/atoonk/packetio"
)

// Returning a batch at once leaves what returning its frames one at a time does,
// or leaves nothing done and says so.
func TestABatchGoesBackLikeItsFrames(t *testing.T) {
	const first, count, size, origin = 5, 40, 2048, 1 << 40
	rnd := rand.New(rand.NewSource(1))
	taken, refused := map[string]int{}, map[string]int{}
	for i := 0; i < 5000; i++ {
		one, all := New(first, count, size), New(first, count, size)
		var out []uint64
		lent := 0
		for j := 0; j < 1+rnd.Intn(3); j++ {
			n := rnd.Intn(count / 2)
			pop := (*Frames).Pop
			if rnd.Intn(3) == 0 {
				pop = (*Frames).PopOwn
			}
			got := pop(one, n, nil)
			if !slices.Equal(got, pop(all, n, nil)) {
				t.Fatal("two pools differ")
			}
			out = append(out, got...)
		}
		lent = one.lentN
		rnd.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
		out = out[:rnd.Intn(len(out)+1)]
		bad := ""
		if len(out) > 0 {
			at := rnd.Intn(len(out))
			switch rnd.Intn(8) {
			case 0:
				bad, out[at] = "before", (first-1)*size
			case 1:
				bad, out[at] = "after", (first+count)*size
			case 2:
				bad, out[at] = "inside a frame", out[at]+64
			}
		}
		if rnd.Intn(8) == 0 {
			bad = "too many"
			for len(out) <= count {
				out = append(out, first*size)
			}
		}
		inside := rnd.Intn(2) == 0
		var descs []packetio.Desc
		vas := slices.Clone(out)
		for j, a := range out {
			descs = append(descs, packetio.Desc{Addr: a + uint64(rnd.Intn(size-64)), Len: 60})
			vas[j] += origin
		}
		before := slices.Clone(all.free)
		kind, ok := "addresses", false
		if inside && bad != "inside a frame" {
			kind, ok = "descriptors", all.PushDescs(descs)
		} else {
			ok = all.PushAll(vas, origin)
		}
		if want := bad == "" && lent == 0 && !Checked(); ok != want {
			t.Fatalf("%s, %q, %d lent: %v", kind, bad, lent, ok)
		}
		if !ok {
			refused[kind]++
			if !slices.Equal(all.free, before) || all.Rejected() != 0 {
				t.Fatalf("%s, %q: refused, and it changed the pool", kind, bad)
			}
			continue
		}
		taken[kind]++
		for _, a := range out {
			one.Push(a)
		}
		if !slices.Equal(one.free, all.free) {
			t.Fatalf("%s: the pools differ", kind)
		}
	}
	if !Checked() && (len(taken) != 2 || len(refused) != 2) {
		t.Errorf("took %v and refused %v", taken, refused)
	}
}
