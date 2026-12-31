//go:build linux && cgo && dpdk && (amd64 || arm64)

package eal

/*
#include <stdlib.h>
#include "shim.h"
#include <rte_version.h>
#include "arena.h"
*/
import "C"

import (
	"errors"
	"fmt"
	"sync"
	"time"
	"unsafe"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk/internal/mbuf"
)

// Arena is frame memory that several ports receive into and send from: one region, one
// mempool, one stack. arena.h says what holds for it.
//
// Once anything about it is wrong it has a fault, for good. Then it gives no frame and
// takes none back, and its memory stays until the process ends, because a card may still
// write to it.
type Arena struct {
	// mu is around c and mp in Level, Fault and Retire, which any goroutine may call while another one is in Free.
	// All other calls are for one goroutine at a time, and Free is one of them.
	mu     sync.Mutex
	c      *C.struct_pio_arena
	mp     unsafe.Pointer
	region *Region
	layout mbuf.Layout
	frames int

	// booked has the number of the booking for each place that a port has, and bookings how many there were.
	// Whoever comes with a place has to have this booking: the place itself goes to the next port. Both are
	// under mu.
	booked   map[int]uint64
	bookings uint64
}

// Pool is what a receive queue takes its buffers from.
type Pool interface{ mempool() unsafe.Pointer }

func (m *Mempool) mempool() unsafe.Pointer { return m.mp }
func (a *Arena) mempool() unsafe.Pointer   { return a.mp }

// Fault is why an arena ended.
type Fault struct {
	Reason FaultReason
	Doing  string // what the thread that saw it was doing, or empty
	Port   int    // -1 if it is not known
	Frame  int    // -1 if it is not one
	Owner  uint8  // who had the frame. 0 is nobody, or not known
}

// FaultReason is one of the reasons in arena.h.
type FaultReason int

const (
	FaultFree    FaultReason = C.PIO_FAULT_FREE
	FaultTake    FaultReason = C.PIO_FAULT_TAKE
	FaultBusy    FaultReason = C.PIO_FAULT_BUSY
	FaultOver    FaultReason = C.PIO_FAULT_OVER
	FaultAlien   FaultReason = C.PIO_FAULT_ALIEN
	FaultExtra   FaultReason = C.PIO_FAULT_EXTRA
	FaultMissing FaultReason = C.PIO_FAULT_MISSING
	FaultCensus  FaultReason = C.PIO_FAULT_CENSUS
	FaultRetired FaultReason = C.PIO_FAULT_RETIRED
	FaultGave    FaultReason = C.PIO_FAULT_GAVE
	FaultShared  FaultReason = C.PIO_FAULT_SHARED
	FaultSegs    FaultReason = C.PIO_FAULT_SEGS
	FaultNext    FaultReason = C.PIO_FAULT_NEXT
	FaultPool    FaultReason = C.PIO_FAULT_POOL
	FaultElse    FaultReason = C.PIO_FAULT_ELSEWHERE
	FaultBuffer  FaultReason = C.PIO_FAULT_BUFFER
	FaultLength  FaultReason = C.PIO_FAULT_LENGTH
	FaultGone    FaultReason = C.PIO_FAULT_GONE
	FaultCount   FaultReason = C.PIO_FAULT_COUNT
	FaultRefused FaultReason = C.PIO_FAULT_REFUSED
	FaultSent    FaultReason = C.PIO_FAULT_SENT
	FaultFreed   FaultReason = C.PIO_FAULT_FREED
	FaultKept    FaultReason = C.PIO_FAULT_KEPT
	FaultStack   FaultReason = C.PIO_FAULT_STACK
	FaultTook    FaultReason = C.PIO_FAULT_TOOK

	// FaultClosed is of a queue whose port has closed, and not of the arena.
	FaultClosed FaultReason = -1
	// FaultNoArena is of an arena whose memory was given back.
	FaultNoArena FaultReason = -2
	// FaultPlace is of a place that is not one of the arena's, and not of the arena.
	FaultPlace FaultReason = -3
)

var faultText = map[FaultReason]string{
	FaultFree:    "a driver freed buffers on a thread of its own",
	FaultTake:    "a driver took buffers on a thread of its own",
	FaultBusy:    "two calls used the frame memory at the same time",
	FaultOver:    "the driver took more buffers than the port has booked",
	FaultAlien:   "the driver came with a buffer that is not one of the arena's",
	FaultExtra:   "the driver freed a buffer that the port did not have, or had freed before",
	FaultMissing: "the port is closed, and its driver has not freed all of its buffers",
	FaultCensus:  "the frames do not add up: each has to be in one place, once",
	FaultRetired: "the arena has ended, and its Err says why",
	FaultGave:    "the driver delivered a buffer that was not in its receive ring",
	FaultShared:  "a buffer's reference count is not 1, so somebody else may have it",
	FaultSegs:    "a buffer says that its packet has another number of buffers",
	FaultNext:    "a buffer has another one behind it",
	FaultPool:    "a buffer says that it is from another mempool",
	FaultElse:    "a buffer says that its packet is in another one",
	FaultBuffer:  "a buffer is not where the frame has it",
	FaultLength:  "a packet does not fit into its buffer, or its two lengths differ",
	FaultCount:   "the driver says that it did more packets than it was asked to",
	FaultRefused: "the driver changed or freed a packet that it did not take",
	FaultSent:    "a frame was sent that is not the caller's",
	FaultFreed:   "a frame was freed that is not the caller's",
	FaultKept:    "a frame was kept that is not the caller's",
	FaultStack:   "a free frame has an owner",
	FaultTook:    "the driver took a receive buffer while it was sending",
	FaultGone:    "the port was closed, but not by its device",
	FaultClosed:  "the port of this queue is closed",
	FaultNoArena: "the arena is closed, and its memory was given back",
	FaultPlace:   "the port has no such place in the arena, or has given it back",
}

const (
	faults = C.PIO_FAULTS
	doings = C.PIO_DOINGS
)

var doingText = map[C.uint32_t]string{
	C.PIO_DOING_BUILD: "building the arena", C.PIO_DOING_BOOK: "booking", C.PIO_DOING_CONFIGURE: "configuring",
	C.PIO_DOING_SETUP: "setting up a queue", C.PIO_DOING_START: "starting", C.PIO_DOING_STOP: "stopping",
	C.PIO_DOING_CLOSE: "closing", C.PIO_DOING_REMOVE: "detaching", C.PIO_DOING_CHECK: "checking the frames",
	C.PIO_DOING_TEST: "testing", C.PIO_DOING_RECEIVE: "receiving from", C.PIO_DOING_SEND: "sending to",
	C.PIO_DOING_ALLOC: "taking frames", C.PIO_DOING_RELEASE: "freeing frames", C.PIO_DOING_RECOVER: "recovering frames",
}

func faultOf(w C.uint64_t) *Fault {
	if w == 0 {
		return nil
	}
	// How arena.c puts it together.
	f := &Fault{Reason: FaultReason(w >> 56), Doing: doingText[C.uint32_t(w>>48&0xff)],
		Port: int(w >> 32 & 0xffff), Frame: int(w & 0xffffff), Owner: uint8(w >> 24 & 0xff)}
	if f.Port == C.PIO_NO_PORT {
		f.Port = -1
	}
	if f.Frame == C.PIO_NO_FRAME {
		f.Frame = -1
	}
	return f
}

func (f *Fault) Error() string {
	s := "dpdk: " + faultText[f.Reason]
	if f.Frame >= 0 {
		s += fmt.Sprintf(" (frame %d%s)", f.Frame, ownerText(f.Owner))
	}
	switch {
	case f.Doing != "" && f.Port >= 0:
		s += fmt.Sprintf(", while %s port %d", f.Doing, f.Port)
	case f.Doing != "":
		s += ", while " + f.Doing
	case f.Port >= 0:
		s += fmt.Sprintf(", port %d", f.Port)
	}
	return s
}

// Is makes a fault one of the errors that all backends have.
func (f *Fault) Is(target error) bool {
	if f.Reason == FaultClosed || f.Reason == FaultNoArena {
		return target == packetio.ErrClosed
	}
	return target == packetio.ErrQueueFailed
}

func ownerText(owner uint8) string {
	switch owner {
	case 0:
		return ""
	case OwnerPool:
		return ", which is free"
	case OwnerCaller:
		return ", which the caller has"
	}
	return ", which is in a receive or send ring"
}

// err is f as an error, or nil.
func (f *Fault) err() error {
	if f == nil {
		return nil
	}
	return f
}

// beside is err, and f if there is one.
func (f *Fault) beside(err error) error {
	if f == nil {
		return err
	}
	return errors.Join(err, f)
}

// NewArena reserves the memory, builds the mempool over it and checks it.
func NewArena(name string, l mbuf.Layout, frames, socket int) (*Arena, error) {
	r, err := ReserveRegion(name, frames*l.Stride, l.FrameSize, socket)
	if err != nil {
		return nil, err
	}
	a := &Arena{region: r, layout: l, frames: frames, booked: map[int]uint64{}}
	var (
		errbuf [errLen]C.char
		rc     C.int
	)
	c := C.CString(name)
	defer C.free(unsafe.Pointer(c))
	onEAL(func() {
		rc = C.pio_arena_new(c, unsafe.Pointer(&r.Bytes[0]), C.uint64_t(r.PageSize), C.uint32_t(frames),
			C.uint32_t(l.Stride), C.uint32_t(l.BufferLen()), C.int(socket), &a.mp, &a.c, &errbuf[0], errLen)
	})
	if rc != 0 {
		return nil, errors.Join(withLog(cerr(&errbuf[0], "the mempool for %s", name)), r.Free())
	}
	// No driver has seen it: what is wrong with it is no reason to keep the memory.
	if err := (&Mempool{mp: a.mp, region: r, layout: l, frames: frames}).Check(); err != nil {
		return nil, errors.Join(err, a.freeMemory(a.mp, a.c))
	}
	return a, nil
}

// Region is the memory of the frames.
func (a *Arena) Region() *Region { return a.region }

// Level is how many frames are on the stack, and 0 once the memory is gone.
func (a *Arena) Level() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.c == nil {
		return 0
	}
	return int(C.pio_arena_level(a.c))
}

// Fault is why the arena has ended, or nil.
func (a *Arena) Fault() *Fault {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.c == nil {
		return nil
	}
	return faultOf(C.pio_arena_fault(a.c))
}

// Retire ends the arena because of what happened to a port, and returns its first fault: this one, or
// one from before.
func (a *Arena) Retire(p Port) *Fault {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.c == nil {
		return nil
	}
	return faultOf(C.pio_arena_retire(a.c, C.uint16_t(p)))
}

// Booking is what a port wants of an arena: Rx receive queues, of which there is one or none, and Tx send
// queues. Their numbers on the port start at RxQueue and TxQueue. Each has RxMost or TxMost frames at once
// at most, except that during a burst a send queue may have the batch as well.
type Booking struct {
	Rx, RxQueue, RxMost int
	Tx, TxQueue, TxMost int
	Longest             int  // packet that the port sends, or 0 if any is right that is in its frame
	Checksums           bool // the receive queue passes on what the card says about them
	Burst               int  // packets the driver is asked for at once, or 0 for PacketBurst
}

// Place is a port's place in an arena, with the queues that it has there. Rx is nil if it has none.
type Place struct {
	Rx      *ArenaRx
	Tx      []*ArenaTx
	a       *Arena
	port    Port
	n       int
	booking uint64
}

// has is whether a port still has this place.
func (a *Arena) has(p *Place) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return p.a == a && p.booking != 0 && a.booked[p.n] == p.booking
}

// Book gives a port a place in the arena.
func (a *Arena) Book(p Port, b Booking) (*Place, error) {
	if b.Rx < 0 || b.Rx > 1 || b.Tx < 0 || b.Rx+b.Tx == 0 || b.Rx == 1 && b.RxMost < 1 {
		return nil, fmt.Errorf("dpdk: a port has at most one receive queue in an arena, and some queue, and not "+
			"%d receive queues of %d buffers and %d send queues", b.Rx, b.RxMost, b.Tx)
	}
	burst := b.Burst
	if burst == 0 {
		burst = PacketBurst
	}
	if burst < 0 || burst > PacketBurst || burst%C.PIO_ARENA_STEP != 0 {
		return nil, fmt.Errorf("dpdk: a driver is asked for %d packets at most, in steps of %d, and not for %d", PacketBurst, C.PIO_ARENA_STEP, burst)
	}
	if a.c == nil {
		return nil, a.gone()
	}
	var (
		n      C.int
		rxMost C.uint32_t
		rx     C.uint8_t
		tx     = make([]C.uint8_t, b.Tx+1) // one more, so that there is a first
	)
	if b.Rx == 1 {
		rxMost = C.uint32_t(b.RxMost)
	}
	onEAL(func() {
		n = C.pio_arena_book(a.c, C.uint16_t(p), rxMost, C.uint32_t(b.Tx), C.uint32_t(b.TxMost), &rx, &tx[0])
	})
	if f := a.Fault(); f != nil {
		return nil, f
	}
	switch n {
	case -1:
		return nil, fmt.Errorf("dpdk: %d ports use this arena, and that is the most it takes", C.PIO_ARENA_PORTS)
	case -2:
		return nil, fmt.Errorf("dpdk: the ports that use this arena want more than %d queues in it", C.PIO_ARENA_QUEUES)
	}
	longest := C.uint32_t(1<<16 - 1)
	if b.Longest > 0 {
		longest = C.uint32_t(b.Longest)
	}
	var (
		life C.uintptr_t
		was  C.uint64_t
	)
	onEAL(func() {
		if was = C.pio_port_life(C.uint16_t(p)); was != 0 {
			life, was = C.uintptr_t(uintptr(unsafe.Pointer(C.pio_port_lives(C.uint16_t(p))))), was-1
		}
	})
	a.mu.Lock()
	a.bookings++
	place := &Place{a: a, port: p, n: int(n), booking: a.bookings}
	a.booked[place.n] = place.booking
	a.mu.Unlock()
	if b.Rx == 1 {
		place.Rx = &ArenaRx{arenaQueue: arenaQueue{a: a, port: p, number: b.RxQueue, owner: uint8(rx)},
			c: C.struct_pio_arena_rx{a: a.c, place: C.uint32_t(n), port: C.uint16_t(p), queue: C.uint16_t(b.RxQueue), owner: rx,
				burst: C.uint16_t(burst), life: life, was: was}}
		if b.Checksums {
			place.Rx.c.checksums = 1
		}
	}
	for i := range b.Tx {
		number := b.TxQueue + i
		place.Tx = append(place.Tx, &ArenaTx{arenaQueue: arenaQueue{a: a, port: p, number: number, owner: uint8(tx[i])},
			c: C.struct_pio_arena_tx{a: a.c, place: C.uint32_t(n), port: C.uint16_t(p), queue: C.uint16_t(number), owner: tx[i],
				longest: longest, life: life, was: was}})
	}
	return place, nil
}

// Unbook takes a place back, after its port has closed. Its queues do nothing from then on. A frame that
// has not come back by then is the arena's fault.
func (a *Arena) Unbook(p *Place) *Fault {
	if p.a != a {
		return &Fault{Reason: FaultPlace, Port: -1, Frame: -1}
	}
	if p.Rx != nil {
		p.Rx.closed.Store(true)
	}
	for _, q := range p.Tx {
		q.closed.Store(true)
	}
	if a.c == nil {
		return a.gone()
	}
	if !a.has(p) {
		return nil // it was given back
	}
	var w C.uint64_t
	onEAL(func() { w = C.pio_arena_unbook(a.c, C.uint32_t(p.n)) })
	if w == 0 {
		a.mu.Lock()
		delete(a.booked, p.n)
		a.mu.Unlock()
	}
	return faultOf(w)
}

// gone is the answer of an arena after Free.
func (a *Arena) gone() *Fault { return &Fault{Reason: FaultNoArena, Port: -1, Frame: -1} }

// KeptError is how many frames the caller still has, which is why the memory was not given back.
type KeptError int

func (e KeptError) Error() string {
	return fmt.Sprintf("dpdk: %d frames of the arena were not released (Recover(nil) releases them)", int(e))
}

// Free gives the memory back if every frame is there, exactly once. Otherwise it returns why
// not, and the memory stays. With a KeptError it can be called again once the caller has released its frames. The caller has closed every port and given its place back.
//
// After it the arena answers every call with a Fault, and does nothing. What Packets returned is no longer
// there.
func (a *Arena) Free() error {
	if a.c == nil {
		return nil
	}
	var kept C.uint32_t
	if a.Fault() == nil {
		onEAL(func() { C.pio_arena_check(a.c, &kept) })
	}
	// Under one lock, so that a Retire comes before this, and the memory stays, or finds the arena gone.
	a.mu.Lock()
	f, places := faultOf(C.pio_arena_fault(a.c)), len(a.booked)
	mp, c := a.mp, a.c
	if f == nil && places == 0 && kept == 0 {
		a.mp, a.c = nil, nil
	}
	a.mu.Unlock()
	if f != nil {
		return f
	}
	if places > 0 {
		return fmt.Errorf("dpdk: the arena still has places for ports, %d of them", places)
	}
	if kept > 0 {
		return KeptError(kept)
	}
	return a.freeMemory(mp, c)
}

func (a *Arena) freeMemory(mp unsafe.Pointer, c *C.struct_pio_arena) error {
	onEAL(func() { C.pio_arena_free(mp, c) })
	return a.region.Free()
}

// SIMDBits is the widest vector that a driver may use.
func SIMDBits() int { return int(C.pio_simd_bits()) }

// Version is that of the DPDK that runs: year, month and minor.
func Version() [3]int {
	return [3]int{int(C.rte_version_year()), int(C.rte_version_month()), int(C.rte_version_minor())}
}

// HoldMost is how many arenas a port can use.
const HoldMost = C.PIO_HOLD_MOST

// Hold is the arenas a port uses. Its methods are the calls of the same names, and hold all of
// them meanwhile, because the driver takes and frees buffers in any of these calls. A nil
// Hold is for a port that has none.
//
// If all that went wrong is a fault of an arena, the error is a *Fault itself, and the call was made and went
// well. An error that only wraps one is about the call.
type Hold struct {
	port   Port
	life   C.uint64_t // which device has the port's number, see pio_port_life
	held   []*Place
	of     []*Arena // where the port is said to have them
	arenas []*C.struct_pio_arena
	places []C.uint32_t
}

// NewHold is a hold for a port, without arenas yet.
func NewHold(p Port) *Hold {
	h := &Hold{port: p}
	onEAL(func() { h.life = C.pio_port_life(C.uint16_t(p)) })
	return h
}

// PortLife is another number once the port was given up, and the next device may have its number. It is 0 if DPDK does
// not say.
func PortLife(p Port) (life uint64) {
	onEAL(func() { life = uint64(C.pio_port_life(C.uint16_t(p))) })
	return life
}

// Known is whether the port will be told from another device that gets its number.
func (h *Hold) Known() bool { return h.life != 0 }

// portLife is 0 for a port without arenas, whose Stop and Close do not mind if it is gone. With arenas that is
// an error: nobody knows then whether the driver has forgotten the memory, and the number may have
// another device by now.
func (h *Hold) portLife() C.uint64_t {
	if h == nil {
		return 0
	}
	return h.life
}

// Add adds an arena in which the port has this place. With a place that is not the port's, or not one in this
// arena, no call is made: its driver could free what another port has.
func (h *Hold) Add(a *Arena, p *Place) {
	h.held = append(h.held, p)
	h.of = append(h.of, a)
	h.arenas = append(h.arenas, a.c)
	h.places = append(h.places, C.uint32_t(p.n))
}

// call has a driver do something, with the arenas held, and returns what became of it.
//
// The error is a *Fault only if the call was made and went well and an arena has a fault all the same. If the
// arenas could not be had, the call was not made. That must not look like the first case: after a stop
// that never was, the card still writes to the memory.
func (h *Hold) call(p Port, doing C.uint32_t, what string, f func(errbuf *C.char) C.int) error {
	var (
		errbuf [errLen]C.char
		rc     C.int
	)
	if h != nil && p != h.port {
		return fmt.Errorf("dpdk: %s: this was not done: the hold is of port %d", what, h.port)
	}
	made, fault := h.do(doing, func() {
		if rc = f(&errbuf[0]); rc != 0 {
			h.end(doing)
		}
	})
	if !made {
		return fmt.Errorf("dpdk: %s: this was not done: %w", what, fault)
	}
	if rc != 0 {
		err := cerr(&errbuf[0], "%s", what)
		if doing == C.PIO_DOING_CONFIGURE || doing == C.PIO_DOING_SETUP || doing == C.PIO_DOING_START {
			err = withLog(err)
		}
		if fault != nil && fault.Reason == FaultRetired { // that is because of err
			return err
		}
		return fault.beside(err)
	}
	return fault.err()
}

// end retires the arenas of a port that did not start, stop or close as it should. The driver may have given back
// buffers that the card still writes to, so this comes before anybody else gets the arenas or the environment's
// thread. A port that did not start has sent nothing: there it is only about the arenas it receives into.
func (h *Hold) end(doing C.uint32_t) {
	if h == nil || doing != C.PIO_DOING_START && doing != C.PIO_DOING_STOP && doing != C.PIO_DOING_CLOSE {
		return
	}
	for i, a := range h.arenas {
		if doing != C.PIO_DOING_START || h.held[i].Rx != nil {
			C.pio_arena_retire(a, C.uint16_t(h.port))
		}
	}
}

// patience is how long a port that is to stop waits for a worker that is still in a call. Such a worker is
// wrong, and it costs the arena. But the call is over in microseconds, and with a port that was not stopped its
// device is lost as well.
const patience = time.Second

// do runs f on the environment's thread with the arenas held, and returns whether it ran.
func (h *Hold) do(doing C.uint32_t, f func()) (ran bool, fault *Fault) {
	if h == nil || len(h.arenas) == 0 {
		onEAL(f)
		return true, nil
	}
	// See Add. It may also have been given back since, and have another port now.
	for i, p := range h.held {
		if p.port != h.port || !h.of[i].has(p) {
			return false, &Fault{Reason: FaultPlace, Port: int(h.port), Frame: -1}
		}
	}
	stopping := doing == C.PIO_DOING_STOP || doing == C.PIO_DOING_CLOSE || doing == C.PIO_DOING_REMOVE
	for start := time.Now(); ; time.Sleep(time.Millisecond) {
		onEAL(func() { ran, fault = h.here(doing, f) })
		if ran || !stopping || time.Since(start) > patience {
			return ran, fault
		}
	}
}

// here is one attempt of do on the goroutine's own thread, to which it has to be locked.
func (h *Hold) here(doing C.uint32_t, f func()) (ran bool, fault *Fault) {
	if w := C.pio_hold_begin(&h.arenas[0], &h.places[0], C.uint32_t(len(h.arenas)), doing, C.uint16_t(h.port)); w != 0 {
		return false, faultOf(w)
	}
	f()
	return true, faultOf(C.pio_hold_end())
}

// Test runs f as a driver would run in one of the calls. It is for tests.
func (h *Hold) Test(f func()) *Fault {
	_, fault := h.do(C.PIO_DOING_TEST, f)
	return fault
}

// The owners of a frame that are not a hardware queue.
const (
	OwnerPool   uint8 = C.PIO_OWNER_POOL
	OwnerCaller uint8 = C.PIO_OWNER_CALLER
)

// ArenaNumbers is how many hardware queues can use one arena.
const ArenaNumbers = C.PIO_ARENA_QUEUES

// Owner is who has a frame. It and setOwner are for tests.
func (a *Arena) Owner(frame uint32) uint8       { return a.owners()[frame] }
func (a *Arena) setOwner(frame uint32, o uint8) { a.owners()[frame] = o }
func (a *Arena) owners() []uint8 {
	return unsafe.Slice((*uint8)(unsafe.Pointer(C.pio_arena_owners(a.c))), a.frames)
}

// Take and Give are what a driver does with the mempool. They are for tests.
func (a *Arena) Take(n int) ([]uint64, bool) { return (&Mempool{VA: uint64(uintptr(a.mp))}).Take(n) }
func (a *Arena) Give(vas []uint64) bool      { return (&Mempool{VA: uint64(uintptr(a.mp))}).Give(vas) }

func Remove(dev DeviceHandle) error { return (*Hold)(nil).Remove(dev) }
func Configure(p Port, nrx, ntx, mtu int, offloads uint32) (uint32, error) {
	return (*Hold)(nil).Configure(p, nrx, ntx, mtu, offloads)
}
func SetupRx(p Port, q, desc, socket int, pool Pool) error {
	return (*Hold)(nil).SetupRx(p, q, desc, socket, pool)
}
func SetupTx(p Port, q, desc, socket int) error { return (*Hold)(nil).SetupTx(p, q, desc, socket) }
func Start(p Port) error                        { return (*Hold)(nil).Start(p) }
func Stop(p Port) error                         { return (*Hold)(nil).Stop(p) }
func Close(p Port) error                        { return (*Hold)(nil).Close(p) }
