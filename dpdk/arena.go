//go:build linux && cgo && dpdk && (amd64 || arm64)

package dpdk

import (
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk/internal/eal"
	"github.com/atoonk/packetio/dpdk/internal/mbuf"
)

// An arena is frame memory for several devices, so that a frame received on one can be sent
// on another without a copy. This is the memory, and how devices come to it and leave it. The packets are
// eal.ArenaRx's and eal.ArenaTx's, and what a program sees of all this is in inplace.go.
//
// One arena belongs to one worker, and a device with queues for several workers uses
// several. Whoever opens and closes devices has stopped all workers of their arenas before.
//
// The memory is only given back when it is certain that no driver knows it any more. In all other
// cases it stays until the process ends, and the arena gives no frame any more: that is what
// retired means here.
type arena struct {
	layout mbuf.Layout
	frames int

	mu     sync.Mutex
	mem    *eal.Arena
	free   int // frames that nobody has booked
	users  int // devices, from before they are opened until they are closed
	why    error
	closed bool
	freed  error // what giving the memory back said
	public *Arena
}

// arenaUse is what a device has in one arena: rx receive queues, none or one, and tx hardware
// send queues. The device's queues are dealt out in the order of its arenas.
type arenaUse struct {
	arena  *arena
	rx, tx int
}

// Beyond its ring a driver has this many buffers at most when it is asked for eal.PacketBurst packets at a
// time: two bursts in ixgbe, one that it took ahead and one that it is about to deliver.
const driverAhead = 2 * eal.PacketBurst

var arenaNumber atomic.Int64

// newArena reserves the memory for this many frames of this usable size.
func newArena(frames, frameSize, socket int) (*arena, error) {
	a := &arena{}
	if err := a.reserve(frames, frameSize, socket); err != nil {
		return nil, err
	}
	return a, nil
}

func (a *arena) reserve(frames, frameSize, socket int) error {
	if err := arenaSize(frames, socket); err != nil {
		return err
	}
	if !eal.Started() {
		return errors.New("dpdk: an arena needs DPDK's environment, and it is not started")
	}
	if err := arenaLayout(""); err != nil {
		return err
	}
	l := newLayout(frameSize, true)
	if err := l.Validate(); err != nil {
		return err
	}
	mem, err := eal.NewArena(fmt.Sprintf("pio_arena_%d", arenaNumber.Add(1)), l, frames, socket)
	if err != nil {
		return err
	}
	a.layout, a.frames, a.mem, a.free = l, frames, mem, frames
	return nil
}

func arenaSize(frames, node int) error {
	if frames <= 0 || frames > maxFrames {
		return fmt.Errorf("dpdk: an arena of %d frames, and it can have 1 to %d", frames, maxFrames)
	}
	if node < -1 {
		return fmt.Errorf("dpdk: an arena on memory node %d; -1 is any", node)
	}
	return nil
}

// arenaLayout is nil if the frames may be spread, for the driver if one is named. An arena has no
// plain layout to go back to: in that one, sending in place is slower than copying.
func arenaLayout(driver string) error { return arenaOn(runtime.GOARCH, driver, eal.IOVAMode()) }

func arenaOn(arch, driver string, iovaMode int) error {
	if why := layoutReason(arch, driver, iovaMode); why != "" {
		return fmt.Errorf("dpdk: %w: an arena needs its frames %d bytes further apart: %s", packetio.ErrUnsupported, strideGap, why)
	}
	return nil
}

// booking is what a use needs: what the driver may have to receive into, and full send rings. The numbers
// of its queues on the port start at rxQueue and txQueue.
func (u arenaUse) booking(cfg config, driver string, rxQueue, txQueue int) eal.Booking {
	return eal.Booking{
		Rx: u.rx, RxQueue: rxQueue, RxMost: cfg.rxDepth + driverAhead,
		Tx: u.tx, TxQueue: txQueue, TxMost: cfg.txDepth,
		Longest:   cfg.mtu + tagsAndHeader,
		Checksums: cfg.checksums,
		Burst:     arenaDrivers[driver].burst,
	}
}

// booked is how many frames an arena keeps for that. A send queue gets the spare as well: some drivers free what
// they have sent only when they are given another packet, and with every frame in a ring there would be none.
func booked(b eal.Booking) (frames int) { return b.Rx*b.RxMost + b.Tx*(b.TxMost+min(b.TxMost, spare)) }

// attach books room for a device, before anything is done to its port.
func (a *arena) attach(p eal.Port, b eal.Booking) (*eal.Place, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.usable(); err != nil {
		return nil, err
	}
	all := booked(b)
	if all > a.free {
		return nil, fmt.Errorf("dpdk: the queues need %d frames of the arena, and %d of its %d are left; make it larger", all, a.free, a.frames)
	}
	// A driver that finds too few for its ring fails half way through its start, and that would end the arena.
	if need, has := b.Rx*b.RxMost, a.mem.Level(); need > has {
		return nil, fmt.Errorf("dpdk: the receive queue needs %d free frames now, and the arena has %d; release some and open the device again", need, has)
	}
	place, err := a.mem.Book(p, b)
	if err != nil {
		if fault := a.usable(); fault != nil {
			return nil, fault
		}
		return nil, err
	}
	a.free -= all
	a.users++
	return place, nil
}

// detach ends what attach began. why is nil if the driver has certainly forgotten the arena's
// memory, and otherwise the reason to doubt it.
func (a *arena) detach(p eal.Port, place *eal.Place, b eal.Booking, why error) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.users--
	if why == nil {
		if f := a.mem.Unbook(place); f != nil {
			if f.Reason == eal.FaultRetired { // because of another device, which says why
				return a.usable()
			}
			why = f
		}
	}
	if why != nil {
		return a.retireLocked(p, why)
	}
	a.free += booked(b)
	return a.usable()
}

// shared is whether more than one device uses the arena.
func (a *arena) shared() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.users > 1
}

// usable is nil, or why the arena cannot be used.
func (a *arena) usable() error {
	if a.closed {
		return errArenaClosed
	}
	if a.why == nil {
		f := a.mem.Fault()
		if f != nil && f.Reason == eal.FaultRetired { // the device that did it is about to say why
			return errors.New("dpdk: the frame memory is out of use until the process ends: a device did not start or stop")
		}
		if f != nil {
			a.why = f
		}
	}
	if a.why != nil {
		return fmt.Errorf("dpdk: the frame memory is out of use until the process ends: %w", a.why)
	}
	return nil
}

var errArenaClosed = fmt.Errorf("dpdk: the arena is closed: %w", packetio.ErrClosed)

// retireLocked takes the arena out of use for good. What is reported is the first thing that went
// wrong, here or in the driver.
func (a *arena) retireLocked(p eal.Port, why error) error {
	if f := a.mem.Retire(p); a.why == nil {
		a.why = why
		if f != nil && f.Reason != eal.FaultRetired {
			a.why = f
		}
	}
	return a.usable()
}

// close gives the memory back, if no device uses it and every frame is there. If it does not,
// it says why, and says it again each time.
func (a *arena) close() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return a.freed
	}
	if a.users > 0 {
		return fmt.Errorf("dpdk: %d devices use the arena", a.users)
	}
	if err := a.usable(); err != nil {
		return err
	}
	err := a.mem.Free()
	if f := a.mem.Fault(); f != nil {
		return a.usable()
	}
	if kept, ok := err.(eal.KeptError); ok {
		return kept // it can be closed once they are released
	}
	a.closed, a.freed = true, err
	if a.public != nil && err == nil {
		a.public.packets, a.public.bytes = nil, nil
	}
	return err
}

// ------------------------------------------------------------- the device

// attachment is a device's part in its arenas.
type attachment struct {
	hold     *eal.Hold
	uses     []arenaUse
	booked   []eal.Booking
	places   []*eal.Place // with the queues, for each use
	openErr  error        // why Open gave up
	startErr error        // why the port did not start
	given    []bool       // for each use: a receive queue was given the mempool, whether the driver took it or not
}

// openOnArenas is openPort from where the memory comes. Everything that can be refused is refused
// before the port is configured.
func (d *Device) openOnArenas(di eal.DevInfo) error {
	cfg := d.cfg
	d.arenas = &attachment{hold: eal.NewHold(d.port)}
	if !d.arenas.hold.Known() {
		return fmt.Errorf("dpdk: DPDK would not say when port %d goes away", d.port)
	}
	if why := arenaRefused(d.info.Driver); why != "" {
		return fmt.Errorf("dpdk: %w: %s cannot use an arena: %s", packetio.ErrUnsupported, d.info.Driver, why)
	}
	if why := d.plainReason; why != "" {
		return fmt.Errorf("dpdk: %w: an arena needs its frames %d bytes further apart: %s", packetio.ErrUnsupported, strideGap, why)
	}
	if err := errors.Join(arenaLayout(d.info.Driver), arenaFits(cfg, di)); err != nil {
		return err
	}
	if err := otherArguments(d.devargs); err != nil {
		return err
	}
	if err := arenaVariant(d.info.Driver, d.devargs, eal.SIMDBits(), d.cfg.frameSize); err != nil {
		return err
	}
	if err := vectorsFixed(d.info.Driver, d.devargs, eal.Version()); err != nil {
		return err
	}
	if len(cfg.arenas) > eal.HoldMost {
		return fmt.Errorf("dpdk: a device can use %d arenas, and this is %d", eal.HoldMost, len(cfg.arenas))
	}
	if err := arenaOptions(cfg); err != nil {
		return err
	}
	var rx, tx int
	d.info.Frames = 0
	for i, u := range cfg.arenas {
		rx, tx = rx+u.rx, tx+u.tx
		d.info.Frames += u.arena.frames
		if slices.ContainsFunc(cfg.arenas[:i], func(o arenaUse) bool { return o.arena == u.arena }) {
			return errors.New("dpdk: a device can use an arena only once")
		}
		if u.arena.layout.FrameSize != cfg.frameSize {
			return fmt.Errorf("dpdk: frames of %d bytes, and the arena's have %d", cfg.frameSize, u.arena.layout.FrameSize)
		}
	}
	if rx != cfg.rxQueues || tx != cfg.txQueues {
		return fmt.Errorf("dpdk: %d receive and %d send queues have an arena, and the device has %d and %d",
			rx, tx, cfg.rxQueues, cfg.txQueues)
	}
	rx, tx = 0, 0
	for i, u := range cfg.arenas {
		err := failAt(fmt.Sprintf("attach %d", i), u.arena.layout.Stride)
		b := u.booking(cfg, d.info.Driver, rx, tx)
		var place *eal.Place
		if err == nil {
			place, err = u.arena.attach(d.port, b)
		}
		if err != nil {
			return err
		}
		d.arenas.uses = append(d.arenas.uses, u)
		d.arenas.booked = append(d.arenas.booked, b)
		d.arenas.places = append(d.arenas.places, place)
		d.arenas.given = append(d.arenas.given, false)
		rx, tx = rx+u.rx, tx+u.tx
		d.arenas.hold.Add(u.arena.mem, place)
	}
	d.layout = cfg.arenas[0].arena.layout
	d.info.Stride = d.layout.Stride

	if _, err := d.steeringRules(d.info.Device); err != nil {
		return err
	}
	var offloads uint32
	if cfg.checksums {
		offloads = eal.RxChecksum
	}
	hold := d.arenas.hold
	if err := failAt("configure", d.layout.Stride); err != nil {
		return err
	}
	applied, err := hold.Configure(d.port, cfg.rxQueues, cfg.txQueues, cfg.mtu, offloads)
	if err != nil {
		return err
	}
	d.rxChecksums = applied&eal.RxChecksum != 0
	for q := 0; q < cfg.txQueues; q++ {
		err := failAt(fmt.Sprintf("setup tx %d", q), d.layout.Stride)
		if err == nil {
			err = hold.SetupTx(d.port, q, cfg.txDepth, d.info.Socket)
		}
		if err != nil {
			return fmt.Errorf("dpdk: send queue %d: %w", q, err)
		}
	}
	q := 0
	for i, u := range cfg.arenas {
		if u.rx == 0 {
			continue
		}
		d.arenas.given[i] = true
		err := failAt(fmt.Sprintf("setup rx %d", q), d.layout.Stride)
		if err == nil {
			err = hold.SetupRx(d.port, q, cfg.rxDepth, d.info.Socket, u.arena.mem)
		}
		if err != nil {
			return fmt.Errorf("dpdk: receive queue %d: %w", q, err)
		}
		q++
	}
	d.ready = true // it can be closed from here on
	if err := failAt("start", d.layout.Stride); err != nil {
		return err
	}
	// The driver may have started the port and an arena failed meanwhile.
	d.started = true
	if err := hold.Start(d.port); err != nil {
		if _, only := err.(*eal.Fault); !only {
			d.arenas.startErr = err
		}
		return err
	}
	if err := failAt("link", d.layout.Stride); err != nil {
		return err
	}
	// The workers of the arenas stand still until Open returns, and with them their other devices.
	wait := linkWait
	if slices.ContainsFunc(cfg.arenas, func(u arenaUse) bool { return u.arena.shared() }) {
		wait = 0
	}
	d.info.LinkUp, d.info.SpeedMbps = eal.WaitLink(d.port, wait)
	// The driver was on its own meanwhile.
	for _, u := range d.arenas.uses {
		if f := u.arena.mem.Fault(); f != nil {
			return f
		}
	}
	return nil
}

// arenaOptions is nil if the options can be had with arenas. Of WithChecksumOffload the device does the half
// that receives, and its Capabilities say so.
func arenaOptions(cfg config) error {
	for _, o := range []struct {
		given     bool
		name, why string
	}{
		{len(cfg.steering.Match) > 0 && !cfg.steering.Promiscuous, "WithSteering", "nothing says which packets go to which arena"},
		{cfg.tso, "WithTSO", "a packet of an arena is one frame"},
		{cfg.ringsPerQueue > 1, "WithRingsPerQueue", "each send queue is one of the card's"},
		{cfg.framesSet, "WithFrames", "the arenas have the frames"},
		{cfg.affinity != nil, "WithAffinity", "the workers belong to the arenas"},
	} {
		if o.given {
			return fmt.Errorf("dpdk: %w: %s with an arena: %s", packetio.ErrUnsupported, o.name, o.why)
		}
	}
	return nil
}

// Around an MTU a driver counts at most this much for the headers in a buffer: the Ethernet header and either
// two tags and the checksum, or in virtio a tag and its own header of 12 bytes.
const arenaHeaders = 30

// tagsAndHeader is by how much a packet may be longer than the MTU: the Ethernet header and two tags. The drivers
// allow as much, and their cards add the checksum.
const tagsAndHeader = 14 + 2*4

// arenaFits is nil if the card can work with these frames and depths. Most of the others DPDK would refuse, too,
// but only after a receive queue was given an arena.
func arenaFits(cfg config, di eal.DevInfo) error {
	for _, q := range []struct {
		name                        string
		queues, depth, min, max, in int
	}{
		{"receive", cfg.rxQueues, cfg.rxDepth, di.MinRxDesc, di.MaxRxDesc, di.RxDescAlign},
		{"send", cfg.txQueues, cfg.txDepth, di.MinTxDesc, di.MaxTxDesc, di.TxDescAlign},
	} {
		if q.queues > 0 && (q.depth < q.min || q.depth > q.max || q.in > 0 && q.depth%q.in != 0) {
			return fmt.Errorf("dpdk: a %s queue of %d, and %s takes %d to %d in steps of %d", q.name, q.depth, di.Driver, q.min, q.max, q.in)
		}
	}
	// With a ring that is no longer than what has to be missing for a refill, there never is one, though the
	// driver takes such a ring. And a packet that is longer than what the card uses of a buffer it spreads over
	// several, and an arena drops those.
	refill, unit := arenaDrivers[di.Driver].refill, arenaDrivers[di.Driver].unit
	if unit == 0 {
		return fmt.Errorf("dpdk: %w: %s cannot use an arena", packetio.ErrUnsupported, di.Driver)
	}
	if least := refill + eal.PacketBurst; refill > 0 && cfg.rxQueues > 0 && cfg.rxDepth < least {
		return fmt.Errorf("dpdk: a receive queue of %d, and with fewer than %d %s may never refill it; raise WithRxDepth",
			cfg.rxDepth, least, di.Driver)
	}
	if least := arenaDrivers[di.Driver].least; cfg.txQueues > 0 && cfg.txDepth < least {
		return fmt.Errorf("dpdk: a send queue of %d, and %s makes it longer if it has fewer than %d; raise WithTxDepth",
			cfg.txDepth, di.Driver, least)
	}
	has := newLayout(cfg.frameSize, true).MaxPacket() / unit * unit
	if need := cfg.mtu + arenaHeaders; cfg.rxQueues > 0 && need > has {
		return fmt.Errorf("dpdk: an MTU of %d needs %d bytes in one buffer, and of frames of %d bytes %s uses %d; "+
			"make the arenas with a larger WithFrameSize", cfg.mtu, need, cfg.frameSize, di.Driver, has)
	}
	return nil
}

// closeOnArenas is Close for a device that has its frames in arenas. The caller holds closeMu.
//
// An arena stays in use only if the driver has certainly forgotten it. That is so if
// no receive queue was given it before Open gave up, or if DPDK stopped and closed the port and says
// that both went well. That all frames have come back proves nothing: the driver may still have the address
// of the mempool, or the card that of a buffer.
func (d *Device) closeOnArenas() error {
	a := d.arenas
	var errs []error
	// failed is whether a call went wrong. An arena's fault in a call that itself went
	// well ends the arena, but the card is stopped.
	failed := func(step string, call func(eal.Port) error) bool {
		err := failAt(step, d.layout.Stride)
		if err == nil {
			err = call(d.port)
		}
		if err == nil {
			return false
		}
		if _, only := err.(*eal.Fault); only {
			errs = append(errs, err)
			return false
		}
		errs = append(errs, fmt.Errorf("dpdk: %s: %w", step, err))
		return true
	}

	var why error      // for every arena
	var whyGiven error // for those that a receive queue was given
	if d.started {
		if failed("stop", a.hold.Stop) {
			why = errors.Join(errs...)
		}
		d.started = false
	}
	if d.ready && failed("close", a.hold.Close) {
		why = errors.Join(errs...)
	}
	if !d.ready {
		if err := d.undoModes(); err != nil {
			errs = append(errs, err)
		}
	}
	switch {
	case why != nil:
		abandon(d.devargs, why)
	case d.ready:
		failed("remove", func(eal.Port) error { return a.hold.Remove(d.handle) })
		forget(d.devargs)
	case slices.Contains(a.given, true):
		// Not every driver can close a port that is only half set up, see Close. So it stays, and may
		// remember the mempool until it is set up again.
		whyGiven = fmt.Errorf("%s was only half set up, and its driver may remember the memory. It did not open: %s",
			d.info.Device, eal.Reason(a.openErr))
	}
	if why == nil && a.startErr != nil {
		// The driver has its buffers back, but it did not see each queue of the card stop: that of ice asks for a
		// queue, does not wait long enough and lets it be.
		// Nothing was sent, so an arena that only has send queues is not concerned.
		whyGiven = fmt.Errorf("%s did not start: %s", d.info.Device, eal.Reason(a.startErr))
	}
	d.handle = nil
	for i, u := range a.uses {
		doubt := why
		if doubt == nil && a.given[i] {
			doubt = whyGiven
		}
		if err := u.arena.detach(d.port, a.places[i], a.booked[i], doubt); err != nil {
			errs = append(errs, err)
		}
	}
	return joinOnce(errs)
}

// joinOnce joins errors, without those that another one says as well: every arena of a device has the same
// reason to end.
func joinOnce(errs []error) error {
	var out []error
	for i, err := range errs {
		if !slices.ContainsFunc(errs[i+1:], func(o error) bool { return strings.Contains(o.Error(), err.Error()) }) {
			out = append(out, err)
		}
	}
	return errors.Join(out...)
}
