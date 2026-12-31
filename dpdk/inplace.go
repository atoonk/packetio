//go:build linux && cgo && dpdk && (amd64 || arm64)

package dpdk

import (
	"errors"
	"fmt"
	"reflect"
	"runtime"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk/internal/eal"
)

// An Arena is frame memory that several devices share, so that a packet which was received on one of them can be
// sent on another without a copy. [NewArena] makes one, and [WithArenas] opens a device with it.
//
// Packets go to and fro as numbers of frames. [Arena.Packets] says where in its frame each packet is, and
// [Arena.Frame] is that frame:
//
//	n, _, err := rx.Receive(frames[:])
//	for _, f := range frames[:n] {
//		p := &packets[f]
//		rewrite(arena.Frame(f)[p.Offset:][:p.Length])
//	}
//	sent, _, err := tx.Send(frames[:n])
//	arena.Release(frames[sent:n])
//
// Receive needs room for ReceiveBurst frames, 32, and one Send takes SendBatch at most, 256: with more frames than
// that, call it again for the rest. A number means a frame of its own arena only. Another arena has the same numbers.
//
// An arena belongs to one goroutine: only that one receives, sends, allocates and releases, on all of its devices.
// NumFree and Err may be called from anywhere. A program with several workers has an arena for each, and a queue of
// every device in each arena. No worker may be in a call, or make one, while a device of its arena is opened or closed.
//
// A frame belongs to the arena while it is free, to a device while it is in one of its queues, and otherwise to the
// program: from Receive or Alloc until Send has taken it or Release has freed it. The program may keep a frame as
// long as it likes, but a receive queue that finds no free frame cannot take what arrives.
//
// Sent frames come back by themselves, but not at once: a driver looks for them when it is given more to send. A
// queue that sends nothing more keeps up to its depth of them, also while its link is down.
//
// Releasing a frame twice, or sending one that is not the program's, would let a card write into a packet that
// somebody is working on. When the arena notices, it ends: from then on every call fails, and the memory stays
// until the process ends. [Arena.Err] says why. It cannot notice everything. The number of a released frame is
// soon used for another packet, and then a program that releases the old one once more has released the new one. The
// next call for that packet fails, though it is right, or a card writes into it. So forget a number once it is
// sent or released.
//
// An Arena must not be copied.
type Arena struct {
	arena
	packets []Packet
	bytes   []byte
	first   int
	stride  int
}

// Packet is where in its frame a packet is, and what is known about it:
//
//	Offset, Length uint16 // where it is in what Frame returns
//	Tag            uint16 // of a received packet: what SetTag has said
//	Options        uint16 // of a received packet, with WithChecksumOffload: packetio.OptL3ChecksumOK and OptChecksumOK
//	User           uint64 // the program's; 0 when a packet is received
//
// Send reads Offset and Length, and as long as the program has the frame it may write all of it.
type Packet = eal.ArenaPacket

// ReceiveBurst is the least room that Receive needs, and SendBatch the most packets that one Send takes.
const (
	ReceiveBurst = eal.PacketBurst
	SendBatch    = eal.PacketBatch
)

// NewArena reserves memory for this many frames, on this memory node, or on any if it is -1. Of the options it uses
// [WithFrameSize], and if DPDK is not running yet also [WithoutHugePages], [WithEALArgs] and [WithLogLevel]. Any
// other one is an error.
//
// A frame is 4096 bytes unless WithFrameSize says otherwise, twice as much as elsewhere. Many Intel cards use a buffer
// in steps of 1024 bytes, and of a frame of 2048 only 1024 would be left for a packet. Of the 4096 bytes [Arena.Frame]
// returns 3904, and a received packet has 3776 of those at most.
//
// A device needs as many frames for every queue as its depth and 64 more, so with one receive and one send queue of the
// default depth 2176. Open says so if there are too few, but they are not kept apart: a program that holds too many
// leaves none to receive into. What it wants to hold itself comes on top.
//
// The error is a [packetio.ErrUnsupported] on arm64, and where cards are given physical addresses, which is so on a
// machine without an IOMMU, and also on one with an IOMMU if vfio is set to allow cards without. A program can then open its devices without an arena, and copy.
//
// The first NewArena or Open starts DPDK for the whole process. WithEALArgs, WithLogLevel and WithoutHugePages have no
// effect in later ones, so give them to the first. If DPDK does not start, it cannot be tried again. An Open of a virtual
// device that comes first starts DPDK without PCI devices, so with both kinds begin with NewArena.
func NewArena(frames, node int, opts ...Option) (*Arena, error) {
	cfg := defaults()
	cfg.frameSize = 4096
	for _, o := range opts {
		o(&cfg)
	}
	only := defaults()
	only.frameSize, only.noHuge, only.memoryMB, only.logLevel, only.eal = cfg.frameSize, cfg.noHuge, cfg.memoryMB, cfg.logLevel, cfg.eal
	if !reflect.DeepEqual(cfg, only) {
		return nil, errors.New("dpdk: NewArena takes WithFrameSize, WithoutHugePages, WithEALArgs and WithLogLevel, and no other option")
	}
	// DPDK starts once in a process, so what is wrong anyway is refused before.
	if err := errors.Join(only.validate(), arenaSize(frames, node), arenaOn(runtime.GOARCH, "", eal.IOVAVirtual)); err != nil {
		return nil, err
	}
	if err := eal.Init(eal.Args{NoHuge: cfg.noHuge, Memory: cfg.memoryMB, LogLevel: cfg.logLevel, Extra: cfg.eal, Later: true}); err != nil {
		return nil, err
	}
	a := &Arena{}
	a.public = a
	if err := a.reserve(frames, cfg.frameSize, node); err != nil {
		return nil, err
	}
	a.packets, a.bytes = a.mem.Packets(), a.mem.Region().Bytes
	a.first, a.stride = a.layout.ObjHeader+a.layout.MbufSize, a.layout.Stride
	return a, nil
}

// Packets has an entry for each frame, by its number. It is always the same slice, and must not be used after
// Close.
func (a *Arena) Packets() []Packet { return a.packets }

// Frame is the memory of a frame for a packet: its headroom, the packet, and the room behind it.
func (a *Arena) Frame(frame uint32) []byte {
	at := int(frame)*a.stride + a.first
	return a.bytes[at:][:a.layout.BufferLen():a.layout.BufferLen()]
}

// Memory is all of the arena's memory, for programs that work out for themselves where a packet is. What Frame
// returns for frame n starts at first + n*stride and is as long. Nothing outside of that may be written.
func (a *Arena) Memory() (bytes []byte, first, stride int) { return a.bytes, a.first, a.stride }

// NumFree is how many frames are free now, those included that the devices need for their queues.
func (a *Arena) NumFree() int { return a.mem.Level() }

// Alloc takes free frames, for packets that the program makes itself, and returns how many it got. Their entries in
// Packets have an offset with the usual headroom and a length of 0, which has to be set before they are sent.
//
// It leaves nothing for the receive queues. A program that takes many looks at [Arena.NumFree] before.
func (a *Arena) Alloc(frames []uint32) (n int, err error) {
	n, f := a.mem.Alloc(frames)
	return n, public(f)
}

// Release frees frames of the program's.
func (a *Arena) Release(frames []uint32) error { return public(a.mem.Release(frames)) }

// Recover frees every frame that the program has, except for those in kept, and returns how many that were. It is
// for a program that has lost track of them in a panic. A frame in kept that is not the program's, or is there twice,
// ends the arena.
func (a *Arena) Recover(kept []uint32) (n int, err error) {
	n, f := a.mem.Recover(kept)
	return n, public(f)
}

// Err is why the arena has ended, or nil. After Close it is a [packetio.ErrClosed].
func (a *Arena) Err() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.usable()
}

// Close gives the memory back. All devices with the arena have to be closed before, and all frames released. If
// not, it says so, and can be called again: Recover(nil) releases what the program still has. If the arena has ended,
// for example because a card did not stop, the memory stays until the process ends, and Close says why.
func (a *Arena) Close() error { return a.close() }

// ArenaQueues is what a device has in one arena: a receive queue or none, and a number of send queues.
type ArenaQueues struct {
	Arena  *Arena
	Rx, Tx int
}

// WithArenas opens a device whose frames are in these arenas, and with these queues: WithRxQueues, WithTxQueues and
// WithFrameSize are not needed. Given several times, it adds the arenas up. [Device.ArenaRx] and [Device.ArenaTx] return them. They are numbered in the order of the arenas,
// receive and send queues each on their own, and their Arena method says to which arena they belong.
//
// Such a device does not copy, and has none of the queues that packetio.Device describes: NumTxQueues
// and NumRxQueues are 0, and TxQueue, RxQueue, Tx and Rx return nil. With several receive queues the card deals out the packets by a hash of their addresses and ports.
//
// Not every driver can be trusted with memory that it shares with others, and Open fails with
// [packetio.ErrUnsupported] for those that cannot, and for options that do not work with arenas: WithSteering except
// for its Promiscuous field, WithTSO, WithFrames, WithPowerOfTwoFrames, WithAffinity and WithRingsPerQueue of more than 1. A program can then open the device
// without WithArenas, and copy. The error says what it was, also when an option can be changed.
//
// Open waits for the link only if no other device uses one of the arenas, since these stand still meanwhile.
// [Device.Link] says when it is there. If Open fails after it has given an arena to the card, and the card may
// still know it, that arena ends for its other devices, too.
//
// With WithChecksumOffload the card checks what it receives; it does not write checksums.
func WithArenas(queues ...ArenaQueues) Option {
	return func(c *config) {
		if c.arenas == nil { // given twice it adds up
			c.arenas, c.rxQueues, c.txQueues = make([]arenaUse, 0, len(queues)), 0, 0
		}
		for _, q := range queues {
			u := arenaUse{rx: q.Rx, tx: q.Tx}
			if q.Arena != nil {
				u.arena, c.frameSize = &q.Arena.arena, q.Arena.layout.FrameSize
			}
			c.arenas = append(c.arenas, u)
			c.rxQueues, c.txQueues = c.rxQueues+q.Rx, c.txQueues+q.Tx
		}
	}
}

// ArenaRx is a receive queue of a device that was opened with WithArenas.
type ArenaRx struct {
	q     *eal.ArenaRx
	arena *Arena
}

// ArenaTx is a send queue of such a device.
type ArenaTx struct {
	q     *eal.ArenaTx
	arena *Arena
}

// Arena is the arena of the queue. Receive returns numbers of its frames.
func (q *ArenaRx) Arena() *Arena { return q.arena }

// Arena is the arena of the queue. Only its frames may be sent.
func (q *ArenaTx) Arena() *Arena { return q.arena }

// ArenaRx returns receive queue i of a device that was opened with WithArenas, or nil if it has none.
func (d *Device) ArenaRx(i int) *ArenaRx {
	if d.arenas != nil {
		for u, p := range d.arenas.places {
			if p.Rx != nil && p.Rx.Number() == i {
				return &ArenaRx{p.Rx, d.arenas.uses[u].arena.public}
			}
		}
	}
	return nil
}

// ArenaTx returns send queue i of such a device, or nil if it has none.
func (d *Device) ArenaTx(i int) *ArenaTx {
	if d.arenas != nil {
		for u, p := range d.arenas.places {
			for _, q := range p.Tx {
				if q.Number() == i {
					return &ArenaTx{q, d.arenas.uses[u].arena.public}
				}
			}
		}
	}
	return nil
}

// Receive returns the frames of packets that have arrived, and how many bytes the packets have together. It does
// not wait. It asks the driver for ReceiveBurst packets at a time, or fewer where its driver is better off with that, while
// there is room for as many. With room for less than ReceiveBurst it is an error.
//
// After an error nothing was received. If [Arena.Err] is nil the program goes on having its frames, for example when
// only this device is closed. Otherwise no frame may be used any more.
func (q *ArenaRx) Receive(frames []uint32) (n int, bytes uint64, err error) {
	if len(frames) < ReceiveBurst {
		return 0, 0, errShortReceive
	}
	n, bytes, f := q.q.Receive(frames)
	return n, bytes, public(f)
}

var errShortReceive = fmt.Errorf("dpdk: Receive needs room for %d packets or more", ReceiveBurst)

// SetTag is what Receive writes into the Tag of each packet from now on. It is 0 at first.
func (q *ArenaRx) SetTag(tag uint16) { q.q.SetTag(tag) }

// Dropped is how many packets Receive did not return, because they were empty or not in one buffer. A card does that
// only with packets that are longer than its MTU allows. What the card lost for want of buffers is not in it.
// It is for the arena's goroutine.
func (q *ArenaRx) Dropped() uint64 { return q.q.Dropped() }

// Send sends the packets in the first SendBatch of these frames at most. It returns how many the card has taken, and
// how many bytes they have together. The other frames are still the program's.
//
// If one of the packets cannot be sent, none is and the error is a [*BadPacket]. That is so if it is not inside its
// frame, has fewer than 17 bytes, for which some cards stop the queue, or is longer than the device's MTU, 14 bytes of
// header and two tags. So look at the length before you send what another device with a larger MTU has received.
//
// After any other error look at [Arena.Err]. If it is nil none was sent and the program goes on having its frames, for
// example when only this device is closed. Otherwise the arena has ended, some of the packets may have been sent though
// n is 0, and no frame may be used any more.
func (q *ArenaTx) Send(frames []uint32) (n int, bytes uint64, err error) {
	n, bad, bytes, f := q.q.Send(frames)
	if f != nil || bad >= 0 {
		return 0, 0, sendError(bad, f)
	}
	return n, bytes, nil
}

// NumInFlight is how many frames the queue has that are not back yet. A driver looks at what the card has sent only when
// it is given another packet, so they do not all come back by themselves while nothing is sent. It is for the
// arena's goroutine.
func (q *ArenaTx) NumInFlight() int { return q.q.Out() }

func sendError(bad int, f *eal.Fault) error {
	if f != nil {
		return public(f)
	}
	return &BadPacket{bad}
}

// BadPacket is the error of a Send with a packet that is too short, too long or not inside its frame. It is a
// [packetio.ErrBadLength].
type BadPacket struct{ index int }

// Index is where the packet is in the frames that Send was given.
func (e *BadPacket) Index() int { return e.index }

func (e *BadPacket) Error() string {
	return fmt.Sprintf("dpdk: packet %d of the batch has fewer than 17 bytes, is longer than the MTU allows or is not inside its frame, and none was sent", e.index)
}

// Is makes a BadPacket a packetio.ErrBadLength.
func (e *BadPacket) Is(target error) bool { return target == packetio.ErrBadLength }

// public is f as an error. Without this a nil *eal.Fault would be an error that is not nil.
func public(f *eal.Fault) error {
	if f == nil {
		return nil
	}
	return f
}
