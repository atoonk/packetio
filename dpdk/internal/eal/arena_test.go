//go:build linux && cgo && dpdk && (amd64 || arm64)

package eal

import (
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/atoonk/packetio/dpdk/internal/mbuf"
)

const arenaFrames, arenaMost = 100, 40

// arenas makes arenas, and one hold of port 7 on all of them.
func arenas(t *testing.T, n int) ([]*Arena, *Hold) {
	t.Helper()
	start(t)
	h := NewHold(7)
	var as []*Arena
	for i := range n {
		a, err := NewArena(fmt.Sprintf("pio_t_%d_%d", i, testArena()), layoutOf(2048, gaps()[len(gaps())-1]), arenaFrames, -1)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { a.giveBack(t) })
		place, err := a.Book(7, receives(arenaMost))
		if err != nil {
			t.Fatal(err)
		}
		h.Add(a, place)
		as = append(as, a)
	}
	return as, h
}

// giveBack frees the memory of an arena also if it has ended. No card had it, and there is not much for all tests.
func (a *Arena) giveBack(t *testing.T) {
	t.Helper()
	if a.c == nil {
		return
	}
	if err := a.freeMemory(a.mp, a.c); err != nil {
		t.Error(err)
	}
	a.mp, a.c = nil, nil
}

// placeFor is a new place for a port that receives.
func (a *Arena) placeFor(t *testing.T, p Port) *Place {
	t.Helper()
	place, err := a.Book(p, receives(arenaMost))
	if err != nil {
		t.Fatal(err)
	}
	return place
}

// placeAt is the place with this number, whoever has it.
func (a *Arena) placeAt(n int) *Place { return &Place{a: a, n: n, booking: a.booked[n]} }

// receives is a booking of a port that only receives, for tests of the driver's side.
func receives(most int) Booking { return Booking{Rx: 1, RxMost: most} }

var arenaTests int

func testArena() int { arenaTests++; return arenaTests }

// ownThread runs f on a thread that is not the environment's, and waits for it.
func ownThread(f func()) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		f()
	}()
	<-done
}

// An arena in order: all frames are there, laid out as asked, the last one freed is the first one
// taken and ready to receive into, and all the memory is given back.
func TestArenaTakesAndGives(t *testing.T) {
	as, h := arenas(t, 1)
	a := as[0]
	if a.Level() != arenaFrames {
		t.Fatalf("a new arena has %d frames", a.Level())
	}
	l := layoutOf(2048, gaps()[len(gaps())-1])
	fault := h.Test(func() {
		all, ok := a.Take(arenaMost)
		if !ok || a.Level() != arenaFrames-arenaMost {
			t.Errorf("took %d: %v, %d are left", arenaMost, ok, a.Level())
			return
		}
		for _, va := range all {
			if (va-a.region.VA-uint64(l.MbufOffset(0)))%uint64(l.Stride) != 0 {
				t.Errorf("%#x is not where an mbuf starts", va)
			}
		}
		m := int(all[1] - a.region.VA)
		mbuf.PrepareTx(a.region.Bytes, m, a.mempoolVA(), 7, 60) // as it was sent, with another start
		if !a.Give(all[:2]) {
			t.Error("could not give")
		}
		again, _ := a.Take(2)
		if !slices.Equal(again, []uint64{all[1], all[0]}) {
			t.Errorf("gave %#x and took %#x: not the last one first", all[:2], again)
		}
		if off := mbuf.DataOff(a.region.Bytes, m); off != mbuf.Headroom {
			t.Errorf("a buffer that is taken starts at %d", off)
		}
		if !a.Give(append(again, all[2:]...)) {
			t.Error("could not give everything")
		}
	})
	if fault != nil {
		t.Fatal(fault)
	}
	if f := a.Unbook(a.placeAt(0)); f != nil {
		t.Fatal(f)
	}
	if err := a.Free(); err != nil {
		t.Fatal(err)
	}
	if a.region.Bytes != nil || a.Fault() != nil || a.Level() != 0 {
		t.Error("something is left of a freed arena")
	}
}

// Everything a driver or a caller can do wrong ends the arena: it is reported for what it is,
// stays the reason, no frame goes in or out any more, and the memory is not given back.
func TestArenaFaults(t *testing.T) {
	for _, c := range []struct {
		name string
		want FaultReason
		do   func(a *Arena, h *Hold) *Fault
	}{
		{"a free on another thread", FaultFree, func(a *Arena, h *Hold) *Fault {
			return h.Test(func() {
				vas, _ := a.Take(4)
				ownThread(func() { a.Give(vas) })
			})
		}},
		{"an allocation on another thread", FaultTake, func(a *Arena, h *Hold) *Fault {
			return h.Test(func() {
				ownThread(func() {
					if _, ok := a.Take(1); ok {
						t.Error("it got a buffer")
					}
				})
			})
		}},
		{"an allocation outside of any call", FaultTake, func(a *Arena, h *Hold) *Fault {
			a.Take(1)
			return a.Fault()
		}},
		{"more than booked, and back again", FaultOver, func(a *Arena, h *Hold) *Fault {
			return h.Test(func() {
				vas, _ := a.Take(arenaMost)
				if _, ok := a.Take(1); ok {
					t.Error("it got one more than booked")
				}
				a.Give(vas)
			})
		}},
		{"more than booked at once", FaultOver, func(a *Arena, h *Hold) *Fault {
			return h.Test(func() { a.Take(arenaMost + 1) })
		}},
		{"an address inside a frame", FaultAlien, func(a *Arena, h *Hold) *Fault {
			return h.Test(func() { vas, _ := a.Take(2); a.Give([]uint64{vas[0], vas[1] + 64}) })
		}},
		{"an address before the first frame", FaultAlien, func(a *Arena, h *Hold) *Fault {
			return h.Test(func() { a.Take(1); a.Give([]uint64{a.region.VA}) })
		}},
		{"an address behind the last frame", FaultAlien, func(a *Arena, h *Hold) *Fault {
			l := layoutOf(2048, gaps()[len(gaps())-1])
			return h.Test(func() { a.Take(1); a.Give([]uint64{a.region.VA + uint64(l.MbufOffset(arenaFrames*l.Stride))}) })
		}},
		{"the same frame freed in two calls", FaultExtra, func(a *Arena, h *Hold) *Fault {
			return h.Test(func() { vas, _ := a.Take(1); a.Give(vas); a.Give(vas) })
		}},
		{"a buffer that another port has", FaultExtra, func(a *Arena, h *Hold) *Fault {
			h.Test(func() { a.Take(4) })
			place, err := a.Book(8, receives(1))
			if err != nil {
				t.Fatal(err)
			}
			other := NewHold(8)
			other.Add(a, place)
			return other.Test(func() { a.Give([]uint64{a.region.VA + uint64(layoutOf(2048, 0).MbufOffset(0))}) })
		}},
		{"a frame that does not come back", FaultMissing, func(a *Arena, h *Hold) *Fault {
			h.Test(func() { a.Take(1) })
			return a.Unbook(a.placeAt(0))
		}},
		{"the memory is to go, and a driver has a frame", FaultCensus, func(a *Arena, h *Hold) *Fault {
			h.Test(func() { a.Take(1) })
			a.Free()
			if f := a.Fault(); f == nil || a.Owner(uint32(f.Frame)) == OwnerPool {
				return &Fault{} // it names another one
			}
			return a.Fault()
		}},
		{"the right number of frames, one of them twice", FaultExtra, func(a *Arena, h *Hold) *Fault {
			return h.Test(func() { vas, _ := a.Take(2); a.Give([]uint64{vas[0], vas[0]}) })
		}},
		{"a frame on the stack at the end is somebody's", FaultCensus, func(a *Arena, h *Hold) *Fault {
			a.setOwner(arenaFrames-1, OwnerCaller)
			a.Free()
			return a.Fault()
		}},
		{"two calls at once", FaultBusy, func(a *Arena, h *Hold) *Fault {
			var second *Fault
			ran := false
			first := h.Test(func() {
				ownThread(func() { _, second = h.here(0, func() { ran = true }) })
				// The loser has not let go of what the first call holds.
				ownThread(func() { h.here(0, func() { ran = true }) })
			})
			if ran || second == nil || second.Reason != FaultBusy {
				t.Errorf("the second call ran: %v, %v", ran, second)
			}
			return first
		}},
		{"a call within a call", FaultBusy, func(a *Arena, h *Hold) *Fault {
			return h.Test(func() { h.here(0, func() { t.Error("the inner call ran") }) })
		}},
		{"retired", FaultRetired, func(a *Arena, h *Hold) *Fault { return a.Retire(7) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			as, h := arenas(t, 2)
			a, healthy := as[0], as[1]
			f := c.do(a, h)
			if f == nil || f.Reason != c.want {
				t.Fatalf("fault %v, want %q", f, faultText[c.want])
			}
			level := a.Level()
			// A later fault, a call that goes well and one that frees change nothing.
			if g := a.Retire(9); *g != *f {
				t.Errorf("Retire returns %v, and the fault was %v", g, f)
			}
			ownThread(func() { a.Take(1); a.Give([]uint64{1}) })
			if f := h.Test(func() {
				if _, ok := a.Take(1); ok {
					t.Error("it still gives frames")
				}
				a.Give([]uint64{a.region.VA + uint64(layoutOf(2048, 0).MbufOffset(0))}) // the first frame
				if _, ok := healthy.Take(1); c.want != FaultMissing && !ok {
					t.Error("the other arena gives none either")
				}
			}); f == nil {
				t.Error("a call with a broken arena reports nothing")
			}
			if now := a.Fault(); *now != *f {
				t.Errorf("the fault was %v and is %v", f, now)
			}
			if a.Level() != level {
				t.Errorf("%d frames were on the stack, and now %d", level, a.Level())
			}
			if _, err := a.Book(8, receives(1)); err == nil {
				t.Error("it can still be booked")
			}
			for range 2 {
				if err := a.Free(); err == nil || !strings.Contains(err.Error(), faultText[c.want]) {
					t.Errorf("Free: %v", err)
				}
			}
			a.region.Bytes[len(a.region.Bytes)-1] = 1 // or it crashes here
			if f := healthy.Fault(); f != nil {
				t.Errorf("the other arena has a fault, too: %v", f)
			}
		})
	}
}

// A call that cannot have all arenas has none of them, and ends only the one it could not have.
func TestArenaAllOrNone(t *testing.T) {
	as, h := arenas(t, 3)
	second := NewHold(8)
	second.Add(as[1], as[1].placeFor(t, 8))
	if f := second.Test(func() {
		ownThread(func() {
			if _, f := h.here(0, func() { t.Error("it ran") }); f == nil || f.Reason != FaultBusy || f.Port != 7 {
				t.Errorf("fault %v", f)
			}
		})
	}); f == nil {
		t.Error("the call that held it does not know that it has ended")
	}
	for i, a := range as {
		if f := a.Fault(); (f != nil) != (i == 1) {
			t.Errorf("arena %d: %v", i, f)
		}
	}
	free := NewHold(9)
	free.Add(as[0], as[0].placeFor(t, 9))
	free.Add(as[2], as[2].placeFor(t, 9))
	if f := free.Test(func() {}); f != nil {
		t.Errorf("the others were not let go of: %v", f)
	}
}

// An arena that has run dry gives nothing, which is no fault, and goes on with the next frame that comes back.
func TestArenaRunsDry(t *testing.T) {
	as, _ := arenas(t, 1)
	a := as[0]
	place, err := a.Book(2, receives(arenaFrames+1)) // more than there are
	if err != nil {
		t.Fatal(err)
	}
	h := NewHold(2)
	h.Add(a, place)
	if f := h.Test(func() {
		all, ok := a.Take(arenaFrames)
		if !ok || a.Level() != 0 {
			t.Fatalf("%v, and %d frames are left", ok, a.Level())
		}
		if _, ok := a.Take(1); ok || a.Level() != 0 {
			t.Errorf("a frame from an empty stack, and %d are left", a.Level())
		}
		a.Give(all[7:8])
		if _, ok := a.Take(2); ok {
			t.Error("two frames, and there was one")
		}
		if got, ok := a.Take(1); !ok || got[0] != all[7] {
			t.Errorf("got %#x, %v, want %#x", got, ok, all[7])
		}
		a.Give(all)
	}); f != nil {
		t.Errorf("fault %v", f)
	}
	for _, p := range []*Place{place, a.placeAt(0)} {
		if f := a.Unbook(p); f != nil {
			t.Error(f)
		}
	}
	if err := a.Free(); err != nil {
		t.Error(err)
	}
}

// A driver goes on for a while in a call where a fault was found. What it frees then stays where it is, and
// it gets nothing more, though both would have been right without the fault.
func TestArenaRestOfTheCall(t *testing.T) {
	as, _ := arenas(t, 1)
	a, h := as[0], NewHold(1)
	h.Add(a, a.placeFor(t, 1))
	f := h.Test(func() {
		had, ok := a.Take(4)
		if !ok {
			t.Fatal("no buffers")
		}
		a.Give([]uint64{a.region.VA + 1})
		level := a.Level()
		a.Give(had[:2])
		if _, ok := a.Take(1); ok {
			t.Error("it got a buffer")
		}
		if got := a.Level(); got != level {
			t.Errorf("%d frames on the stack, and there were %d", got, level)
		}
	})
	if f == nil || f.Reason != FaultAlien {
		t.Errorf("fault %v", f)
	}
}

// A call within a call is wrong on another arena, too: at its end it would let go of both.
func TestArenaCallWithinACall(t *testing.T) {
	as, _ := arenas(t, 2)
	outer, inner := NewHold(1), NewHold(2)
	outer.Add(as[0], as[0].placeFor(t, 1))
	inner.Add(as[1], as[1].placeFor(t, 2))
	if f := outer.Test(func() {
		if _, f := inner.here(0, func() { t.Error("it ran") }); f == nil || f.Reason != FaultBusy {
			t.Errorf("fault %v", f)
		}
		if v, ok := as[0].Take(1); !ok || !as[0].Give(v) {
			t.Error("the outer call has lost its arena")
		}
	}); f != nil {
		t.Errorf("the outer call: %v", f)
	}
}

// Of many faults at once one is the first. Everyone reads all of it, and it stays.
func TestArenaFirstFault(t *testing.T) {
	for range 200 {
		start(t)
		as, _ := arenas(t, 1)
		a := as[0]
		var wg sync.WaitGroup
		seen := make([]Fault, 8)
		for i := range seen {
			wg.Add(1)
			go func() {
				defer wg.Done()
				switch i % 3 {
				case 0:
					a.Take(1)
				case 1:
					a.Give([]uint64{a.region.VA})
				default:
					a.Retire(Port(i))
				}
				seen[i] = *a.Fault()
			}()
		}
		wg.Wait()
		for _, f := range seen {
			if f != seen[0] || faultText[f.Reason] == "" || f.Reason == FaultRetired && f.Port%3 != 2 {
				t.Fatalf("not one fault: %v", seen)
			}
		}
		if a.Level() != arenaFrames {
			t.Fatalf("%d frames on the stack", a.Level())
		}
		a.giveBack(t)
	}
}

// A place can be had again once it is given back, and there are as many as there are ports.
func TestArenaPlaces(t *testing.T) {
	as, _ := arenas(t, 1)
	a := as[0]
	for i := 1; i < 64; i++ {
		if p, err := a.Book(Port(i), receives(1)); err != nil || p.n != i {
			t.Fatalf("place %d: %v, %v", i, p, err)
		}
	}
	if _, err := a.Book(99, receives(1)); err == nil {
		t.Fatal("there was one more place")
	}
	if f := a.Unbook(a.placeAt(5)); f != nil {
		t.Fatal(f)
	}
	if p, err := a.Book(99, receives(1)); err != nil || p.n != 5 {
		t.Fatalf("after one was given back: %v, %v", p, err)
	}
	for i := range 64 {
		if f := a.Unbook(a.placeAt(i)); f != nil {
			t.Fatal(f)
		}
	}
	if err := a.Free(); err != nil {
		t.Fatal(err)
	}
}

// Whoever adds a fault, something to do or an owner has to say what it is called.
func TestArenaTexts(t *testing.T) {
	for r := FaultReason(1); r < faults; r++ {
		if faultText[r] == "" {
			t.Errorf("fault %d has no text", r)
		}
	}
	texts := 0
	for d := range doingText {
		if d <= 0 || d >= doings {
			t.Errorf("a text for %d, which nobody does", d)
		}
		texts++
	}
	if texts != doings-1 {
		t.Errorf("%d texts for %d things to do", texts, doings-1)
	}
	for owner, want := range map[uint8]string{0: "(frame 7)", OwnerPool: "is free", OwnerCaller: "the caller has", 3: "ring", 255: "ring"} {
		if s := (&Fault{Reason: FaultExtra, Port: -1, Frame: 7, Owner: owner}).Error(); !strings.Contains(s, want) {
			t.Errorf("owner %d: %s", owner, s)
		}
	}
}

// Retire comes before the memory is given back, and then the memory stays, or it comes after that and finds no
// arena. It is never told that it has ended an arena whose memory is gone.
func TestArenaRetireAgainstFree(t *testing.T) {
	before, after := 0, 0
	first := make(chan struct{})
	var takes time.Duration // how long Free runs, so that Retire comes at every moment of it
	for i := range 600 {
		as, _ := arenas(t, 1)
		a := as[0]
		if f := a.Unbook(a.placeAt(0)); f != nil {
			t.Fatal(f)
		}
		said, on := make(chan *Fault), make(chan time.Time)
		go func() {
			start := <-on
			if i == 0 {
				<-first
			}
			for time.Since(start) < takes*time.Duration(i%50)/40 {
			}
			said <- a.Retire(3)
		}()
		start := time.Now()
		on <- start
		err := a.Free()
		if i == 0 {
			takes = time.Since(start)
			close(first)
		}
		switch f := <-said; {
		case (f != nil) != (err != nil):
			t.Fatalf("Retire says %v, and Free %v", f, err)
		case f != nil:
			before++
			a.giveBack(t)
		default:
			after++
		}
	}
	if t.Logf("%d times before, %d after", before, after); before == 0 || after == 0 {
		t.Error("they never met")
	}
}

// A hold is of one port. With another one's place, or for a call to another port, no driver is called: it could
// free what that port has.
func TestHoldIsOfOnePort(t *testing.T) {
	as, h := arenas(t, 1)
	wrong := NewHold(8)
	wrong.Add(as[0], h.held[0])
	if f := wrong.Test(func() { t.Error("it ran") }); f == nil || f.Reason != FaultPlace || f.Port != 8 {
		t.Errorf("with the place of port 7: %v", f)
	}
	for name, call := range map[string]func(Port) error{"Stop": h.Stop, "Close": h.Close, "Start": h.Start} {
		if err := call(8); err == nil || !strings.Contains(err.Error(), "not done: the hold is of port 7") {
			t.Errorf("%s of port 8: %v", name, err)
		}
	}
	if f := as[0].Fault(); f != nil {
		t.Errorf("and that is no fault of the arena's: %v", f)
	}
}
