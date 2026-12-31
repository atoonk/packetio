//go:build linux && cgo && dpdk && (amd64 || arm64)

package eal

import (
	"encoding/binary"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/atoonk/packetio/dpdk/internal/mbuf"
)

// arenaTable reads the table in arena.h: for each step what each of its columns says.
func arenaTable(t *testing.T) (columns []string, steps map[string]map[string]string) {
	t.Helper()
	text, err := os.ReadFile("arena.h")
	if err != nil {
		t.Fatal(err)
	}
	steps = map[string]map[string]string{}
	for _, line := range strings.Split(string(text), "\n") {
		cells := strings.Fields(strings.TrimPrefix(line, " *"))
		if columns == nil {
			if len(cells) > 2 && cells[0] == "step" && cells[1] == "address" {
				columns = cells[1:]
			}
			continue
		}
		if len(cells) != len(columns)+1 {
			return columns, steps
		}
		row := map[string]string{}
		for i, c := range columns {
			row[c] = cells[i+1]
		}
		steps[cells[0]] = row
	}
	t.Fatal("arena.h has no table, or it does not end")
	return nil, nil
}

// TestArenaTable does each step of the table in arena.h with a frame of which one thing is wrong. Where the table
// has an x this ends the arena, for what it is and with the number of the frame. Where it has a letter it does
// not: that is what goes unseen there.
func TestArenaTable(t *testing.T) {
	type rig struct {
		a       *Arena
		in, out *card
		rx      *ArenaRx
		tx      *ArenaTx
		mine    []uint32
	}
	// What can be wrong with an mbuf, by column, and as what it is found.
	type damage struct {
		name string
		why  FaultReason
		do   func(a *Arena, b []byte, m int)
	}
	set16 := func(at int, v uint16) func(*Arena, []byte, int) {
		return func(_ *Arena, b []byte, m int) { binary.NativeEndian.PutUint16(b[m+at:], v) }
	}
	flags := func(v uint64) func(*Arena, []byte, int) {
		return func(_ *Arena, b []byte, m int) { mbuf.SetOlFlags(b, m, v) }
	}
	buffer := func(by uint64) func(*Arena, []byte, int) {
		return func(a *Arena, b []byte, m int) {
			own := a.region.VA + uint64(m) + mbuf.Size
			mbuf.SetBuffer(b, m, own+by, own+by, uint16(a.layout.BufferLen()))
		}
	}
	const refcnt, segs, pktLen, dataLen = 18, 20, 36, 40
	mbufs := map[string][]damage{
		"refcnt": {{"2", FaultShared, set16(refcnt, 2)}, {"0", FaultShared, set16(refcnt, 0)}},
		"segs":   {{"2", FaultSegs, set16(segs, 2)}, {"0", FaultSegs, set16(segs, 0)}},
		"next":   {{"another", FaultNext, func(a *Arena, b []byte, m int) { mbuf.SetNext(b, m, a.vaOf(1)) }}},
		"pool": {{"another", FaultPool, func(_ *Arena, b []byte, m int) { mbuf.SetPool(b, m, mbuf.Pool(b, m)+64) }},
			{"none", FaultPool, func(_ *Arena, b []byte, m int) { mbuf.SetPool(b, m, 0) }}},
		"direct":   {{"external", FaultElse, flags(1 << 61)}, {"indirect", FaultElse, flags(1 << 62)}},
		"buf_addr": {{"another", FaultBuffer, buffer(4096)}, {"a bit further", FaultBuffer, buffer(1)}},
		"length": {{"longer than its buffer", FaultLength, func(_ *Arena, b []byte, m int) {
			binary.NativeEndian.PutUint16(b[m+dataLen:], 60000)
			binary.NativeEndian.PutUint32(b[m+pktLen:], 60000)
		}}, {"two of them", FaultLength, func(_ *Arena, b []byte, m int) { binary.NativeEndian.PutUint32(b[m+pktLen:], 61) }}},
	}

	// A step is done with one frame that harm, if it is there, has changed right before the arena looks. It returns
	// the arena's fault. With alien the address is wrong instead.
	type step struct {
		do func(r *rig, harm func(frame uint32), alien bool) (uint32, *Fault)
		// What a wrong address and a wrong owner are found as.
		address, owner FaultReason
		still          bool // a wrong address has the frame's number all the same
	}
	va := func(r *rig, f uint32, alien bool) uint64 {
		if alien {
			return r.a.vaOf(f) + 64
		}
		return r.a.vaOf(f)
	}
	number := func(r *rig, f uint32, alien bool) uint32 {
		if alien {
			return uint32(r.a.frames)
		}
		return f
	}
	describe := func(r *rig) []uint32 {
		for _, f := range r.mine {
			r.a.packetIn(f, 60)
		}
		return r.mine
	}
	second := func(r *rig) (f uint32) { // of the frames that are taken next
		r.in.seats[0].hold.Test(func() { v, _ := r.a.Take(2); f = r.a.frameOfVA(v[1]); slices.Reverse(v); r.a.Give(v) })
		return f
	}
	free := func(doing int, sent bool) step {
		return step{address: FaultAlien, owner: FaultExtra, do: func(r *rig, harm func(uint32), alien bool) (uint32, *Fault) {
			ring := r.out.rx[0].ring
			if sent {
				r.out.tx[0].done = 0
				r.tx.Send(describe(r))
				ring = r.out.tx[0].ring
			}
			f := r.a.frameOfVA(ring[1])
			back := []uint64{ring[0], va(r, f, alien), ring[2]}
			give := func() { harm(f); r.a.Give(back) }
			switch doing {
			case whileReceiving:
				r.out.rx[0].give, r.out.rx[0].refill = 1, 0
				r.out.rx[0].deliver = func(_ []uint64, _ int) int { return 0 }
				before := r.out.rx[0].deliver
				ring = r.out.rx[0].ring
				f = r.a.frameOfVA(ring[2])
				back = []uint64{ring[1], va(r, f, alien), ring[3]}
				r.out.rx[0].deliver = func(m []uint64, n int) int { give(); return before(m, n) }
				_, _, fault := r.out.seats[0].place.Rx.Receive(make([]uint32, 32))
				return f, fault
			case whileSending:
				r.out.tx[0].before = func([]uint64) { give() }
				more := make([]uint32, 1)
				r.a.Alloc(more)
				r.a.packetIn(more[0], 60)
				_, _, _, fault := r.tx.Send(more)
				return f, fault
			}
			_, fault := r.out.seats[0].hold.doText(driverCalls[doing], give)
			return f, fault
		}}
	}
	delivered := func(r *rig, harm func(uint32), alien bool) (f uint32, fault *Fault) {
		r.in.rx[0].give = 5
		r.in.rx[0].deliver = func(m []uint64, n int) int {
			f = r.a.frameOfVA(m[3])
			harm(f)
			m[3] = va(r, f, alien)
			return n
		}
		_, _, fault = r.rx.Receive(make([]uint32, 32))
		return f, fault
	}
	steps := map[string][]step{
		"lent": {{owner: FaultStack, do: func(r *rig, harm func(uint32), _ bool) (uint32, *Fault) {
			f := second(r)
			harm(f)
			return f, r.in.seats[0].hold.Test(func() { r.a.Take(3) })
		}}},
		"delivered": {{address: FaultAlien, owner: FaultGave, do: delivered}},
		"dropped": {{address: FaultAlien, owner: FaultGave, do: func(r *rig, harm func(uint32), alien bool) (f uint32, fault *Fault) {
			r.in.rx[0].give = 5
			r.in.rx[0].deliver = func(m []uint64, n int) int { // the second buffer of a packet that has two
				f = r.a.frameOfVA(m[4])
				harm(f)
				b, at := r.a.region.Bytes, int(m[3]-r.a.region.VA)
				mbuf.SetNbSegs(b, at, 2)
				mbuf.SetNext(b, at, va(r, f, alien))
				return n - 1
			}
			_, _, fault = r.rx.Receive(make([]uint32, 32))
			return f, fault
		}}, {address: FaultAlien, owner: FaultGave, do: func(r *rig, harm func(uint32), alien bool) (uint32, *Fault) {
			return delivered(r, func(f uint32) { // and one that is empty
				binary.NativeEndian.PutUint16(r.a.region.Bytes[int(r.a.vaOf(f)-r.a.region.VA)+dataLen:], 0)
				harm(f)
			}, alien)
		}}},
		"refused": {{address: FaultRefused, owner: FaultRefused, still: true, do: func(r *rig, harm func(uint32), alien bool) (uint32, *Fault) {
			f := r.mine[4]
			r.out.tx[0].accept = 2
			r.out.tx[0].after = func(m []uint64, n int) int {
				harm(f)
				m[4] = va(r, f, alien)
				return n
			}
			_, _, _, fault := r.tx.Send(describe(r))
			return f, fault
		}}},
		"taken": {{owner: FaultStack, do: func(r *rig, harm func(uint32), _ bool) (uint32, *Fault) {
			f := second(r)
			harm(f)
			_, fault := r.a.Alloc(make([]uint32, 3))
			return f, fault
		}}},
		"sent": {{address: FaultSent, owner: FaultSent, do: func(r *rig, harm func(uint32), alien bool) (uint32, *Fault) {
			d := slices.Clone(describe(r))
			f := d[4]
			harm(f)
			d[4] = number(r, f, alien)
			r.out.tx[0].done = 0
			_, _, _, fault := r.tx.Send(d)
			return f, fault
		}}},
		"released": {{address: FaultFreed, owner: FaultFreed, do: func(r *rig, harm func(uint32), alien bool) (uint32, *Fault) {
			f := r.mine[4]
			harm(f)
			return f, r.a.Release([]uint32{r.mine[1], number(r, f, alien), r.mine[2]})
		}}},
		"recovered": {{address: FaultKept, owner: FaultKept, do: func(r *rig, harm func(uint32), alien bool) (uint32, *Fault) {
			f := r.mine[4]
			harm(f)
			var kept []uint32
			if alien || r.a.Owner(f) != OwnerCaller { // these are looked at in what the caller names
				kept = []uint32{r.mine[1], number(r, f, alien)}
			}
			_, fault := r.a.Recover(kept)
			return f, fault
		}}},
	}
	for doing := range len(driverCalls) {
		steps["freed"] = append(steps["freed"], free(doing, false), free(doing, true))
	}
	steps["freed"] = append(steps["freed"], free(whileReceiving, false), free(whileSending, true))

	columns, table := arenaTable(t)
	for _, c := range append([]string{"address", "owner"}, mapKeys(mbufs)...) {
		if !slices.Contains(columns, c) {
			t.Errorf("the table has no %s", c)
		}
	}
	cells, unseen := 0, 0
	for name, row := range table {
		ways := steps[name]
		if ways == nil && name != "built" { // which is over before a test can do anything
			t.Errorf("nothing does the step %s", name)
		}
		for way, s := range ways {
			run := func(what string, want FaultReason, frame bool, harm func(r *rig, f uint32), alien bool) {
				t.Helper()
				r := &rig{a: packetArena(t, 200), mine: make([]uint32, 8)}
				r.in, r.out = newCard(t, 0, 32, 1, 1, r.a), newCard(t, 1, 32, 1, 1, r.a)
				r.rx, r.tx = r.in.seats[0].place.Rx, r.out.seats[0].place.Tx[0]
				r.a.Alloc(r.mine)
				f, fault := s.do(r, func(f uint32) {
					if harm != nil {
						harm(r, f)
					}
				}, alien)
				switch {
				case want == 0 && fault != nil:
					t.Errorf("%s %d, %s: %v, and nothing is to be seen", name, way, what, fault)
				case want != 0 && (fault == nil || fault.Reason != want || frame && fault.Frame != int(f) || !frame && fault.Frame != -1):
					t.Errorf("%s %d, %s: %v, want %q of frame %d", name, way, what, fault, faultText[want], f)
				}
				if want == 0 || fault == nil {
					return
				}
				// The other frames are still with whom they were: the caller's, and what is on the stack.
				free, level := 0, r.a.Level()
				for i := range uint32(r.a.frames) {
					if i != f && r.a.Owner(i) == OwnerPool {
						free++
					}
				}
				if want == FaultStack {
					level-- // the wrong one is there as well
				}
				if free != level {
					t.Errorf("%s %d, %s: %d frames say they are free, and %d are on the stack", name, way, what, free, level)
				}
				for _, i := range r.mine {
					if o := r.a.Owner(i); name != "freed" && name != "refused" && i != f && o != OwnerCaller {
						t.Errorf("%s %d, %s: frame %d was the caller's and has owner %d", name, way, what, i, o)
					}
				}
			}
			run("nothing wrong", 0, false, nil, false)
			for _, c := range columns {
				cells++
				switch cell := row[c]; {
				case c == "address" && cell == "x":
					run(c, s.address, s.still, nil, true)
				case c == "owner" && cell == "x":
					run(c, s.owner, true, func(r *rig, f uint32) { r.a.setOwner(f, 0) }, false)
				case cell == "x":
					for _, d := range mbufs[c] {
						run(c+" "+d.name, d.why, true, func(r *rig, f uint32) {
							d.do(r.a, r.a.region.Bytes, int(r.a.vaOf(f)-r.a.region.VA))
						}, false)
					}
				case cell == "b" || cell == "d" || cell == "-":
					// The arena's own number, what a chain has instead, and no packet.
				default:
					unseen++
					for _, d := range mbufs[c] {
						run(c+" "+d.name, 0, false, func(r *rig, f uint32) {
							d.do(r.a, r.a.region.Bytes, int(r.a.vaOf(f)-r.a.region.VA))
						}, false)
					}
				}
			}
		}
	}
	t.Logf("%d cells, %d of what goes unseen", cells, unseen)
}

// The calls in which a driver may free both kinds of buffers, as doingText has them.
var driverCalls = []string{"configuring", "setting up a queue", "starting", "stopping", "closing", "detaching", "testing"}

const (
	whileReceiving = -1
	whileSending   = -2
)

// doText is do for the call that has this text: a test cannot name the number, which is C's.
func (h *Hold) doText(doing string, f func()) (bool, *Fault) {
	for n, s := range doingText {
		if s == doing {
			return h.do(n, f)
		}
	}
	panic("no call is " + doing)
}

func mapKeys[V any](m map[string]V) (keys []string) {
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}
