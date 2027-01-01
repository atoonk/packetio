//go:build linux && cgo && dpdk && (amd64 || arm64)

package dpdk

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk/internal/eal"
)

// notClosed are the devices whose driver did not stop or close, with the reason. The card may still write to
// memory it was given, so this process does not touch them again.
var notClosed struct {
	sync.Mutex
	why map[string]error
}

// deviceOf is the device in a specification without its arguments. A PCI address has one spelling here, the
// kernel's. The name of a virtual device is as it was given, as it is in DPDK.
func deviceOf(devargs string) string {
	name, _, _ := strings.Cut(devargs, ",")
	if !safePCIAddr(name) {
		return name
	}
	if strings.Count(name, ":") == 1 {
		name = "0000:" + name
	}
	return strings.ToLower(name)
}

func abandon(devargs string, why error) {
	notClosed.Lock()
	defer notClosed.Unlock()
	if notClosed.why == nil {
		notClosed.why = map[string]error{}
	}
	notClosed.why[deviceOf(devargs)] = why
}

// abandoned is why Open must not touch a device, or nil. A device that is made of others could bring back one
// of those that were left, so after the first one no such device is opened any more.
func abandoned(devargs string) error {
	notClosed.Lock()
	defer notClosed.Unlock()
	for name, why := range notClosed.why {
		if hasMembers(devargs) {
			return fmt.Errorf("dpdk: %w: %s is made of other devices, and %s did not close when it was used before. "+
				"Restart the program to open it: %w", packetio.ErrUnsupported, deviceOf(devargs), name, why)
		}
	}
	if why := notClosed.why[deviceOf(devargs)]; why != nil {
		return fmt.Errorf("dpdk: %s did not close when it was used before, and its driver may still write to its "+
			"old memory. Restart the program to use it again: %w", deviceOf(devargs), why)
	}
	return nil
}

// probed are the arguments that this process gave each device when it brought it up. A failed Open leaves the
// device up, and the next one does not give it new ones.
var probed struct {
	sync.Mutex
	args map[string]string
}

func remember(devargs string) {
	probed.Lock()
	defer probed.Unlock()
	if probed.args == nil {
		probed.args = map[string]string{}
	}
	probed.args[deviceOf(devargs)] = devargs
}

// forget is for a device that is gone from DPDK.
func forget(devargs string) {
	probed.Lock()
	defer probed.Unlock()
	delete(probed.args, deviceOf(devargs))
}

// otherArguments is not nil if the device was brought up with other arguments than these, or nobody knows which.
func otherArguments(devargs string) error {
	probed.Lock()
	defer probed.Unlock()
	was, ok := probed.args[deviceOf(devargs)]
	if !ok { // DPDK brings the first one up as it starts
		for _, first := range eal.Devices() {
			if deviceOf(first) == deviceOf(devargs) {
				was, ok = first, true
			}
		}
	}
	if !ok {
		return fmt.Errorf("dpdk: %w: DPDK was told about %s in another way, for example WithEALArgs, and with which arguments "+
			"is not known here. For an arena give them to Open", packetio.ErrUnsupported, deviceOf(devargs))
	}
	if was != devargs {
		return fmt.Errorf("dpdk: %s is still up from an Open that failed, with other arguments (%q). Open it with those", deviceOf(devargs), was)
	}
	return nil
}

// inUse is which device has each port. DPDK gives the number of a port that is gone to the next one, so its life
// belongs to it.
var inUse struct {
	sync.Mutex
	by map[eal.Port]portUser
}

type portUser struct {
	device *Device
	life   uint64
}

// comeAndGo is held from looking for a device's port until it is claimed, and while one is closed and removed. So nobody
// finds a port that is on its way out, whose number may be another device's right after. All of that waits for the
// environment's thread anyway.
var comeAndGo sync.Mutex

// find is a device on the port of this name, which it has claimed.
func find(devargs string, cfg config) (*Device, error) {
	comeAndGo.Lock()
	defer comeAndGo.Unlock()
	if err := errors.Join(abandoned(devargs), notTogether(devargs, len(cfg.arenas) > 0)); err != nil {
		return nil, err
	}
	port, err := open(devargs)
	if err != nil {
		return nil, err
	}
	// The device handle is taken now, while the port still exists: closing the
	// port releases its id and with it the only route back to the device.
	d := &Device{port: port, handle: eal.Handle(port), devargs: devargs, cfg: cfg}
	if err := d.claim(); err != nil {
		return nil, err
	}
	return d, nil
}

// claim takes the port for d. A second device on it would change the port's modes before DPDK says that it is busy.
func (d *Device) claim() error {
	life := eal.PortLife(d.port)
	inUse.Lock()
	defer inUse.Unlock()
	if u, ok := inUse.by[d.port]; ok && u.life == life {
		return fmt.Errorf("dpdk: %s is already open in this process", deviceOf(d.devargs))
	}
	if inUse.by == nil {
		inUse.by = map[eal.Port]portUser{}
	}
	inUse.by[d.port] = portUser{d, life}
	return nil
}

// notTogether is not nil if this device has an arena and DPDK has one that is made of others, or the other way round.
// DPDK would stop a member and take it for itself, and an arena would be lost with it. Which the members are is not known
// here: they may be named by their port's number, or later, or by a program. So it is DPDK that is asked for the first
// kind, which also knows those that Open did not finish, or did not make. The caller holds comeAndGo.
func notTogether(devargs string, arena bool) error {
	members := hasMembers(devargs)
	if arena && members {
		return fmt.Errorf("dpdk: %w: %s is made of other devices, and cannot use an arena", packetio.ErrUnsupported, deviceOf(devargs))
	}
	if arena {
		if name := eal.MadeOfOthers(); name != "" {
			return fmt.Errorf("dpdk: %w: %s cannot have an arena while DPDK has %s, which is made of other devices and could "+
				"take it over. Without an arena it opens", packetio.ErrUnsupported, deviceOf(devargs), name)
		}
		return nil
	}
	inUse.Lock()
	defer inUse.Unlock()
	for _, u := range inUse.by {
		if members && len(u.device.cfg.arenas) > 0 {
			return fmt.Errorf("dpdk: %w: %s cannot be opened while %s is open with an arena: it is made of other devices, and "+
				"could take that one over", packetio.ErrUnsupported, deviceOf(devargs), deviceOf(u.device.devargs))
		}
	}
	return nil
}

// unclaim is for a device that has closed.
func (d *Device) unclaim() {
	inUse.Lock()
	defer inUse.Unlock()
	if inUse.by[d.port].device == d {
		delete(inUse.by, d.port)
	}
}

// hasMembers is whether a device is made of others. DPDK finds the driver of a virtual device by how its name
// begins.
func hasMembers(devargs string) bool {
	return slices.ContainsFunc([]string{"net_bonding", "net_failsafe", "net_vdev_netvsc"},
		func(driver string) bool { return strings.HasPrefix(devargs, driver) })
}

// arenaDriver is what the source of a driver says about using an arena.
type arenaDriver struct {
	refused string // why it may not have one, or empty
	refill  int    // it gives the card new buffers only when more than so many are missing
	unit    int    // the card uses buffers in units of so many bytes
	simd    int    // it may be used with vectors of so many bits at most, or 0 if with any
	vectors int    // and with so many at least, unless rx_vec_en=0 tells it not to use any
	least   int    // it makes a shorter send ring longer without a word, and then takes more packets than were booked
	burst   int    // it is asked for so many packets at a time, or 0 for eal.PacketBurst
}

// arenaDrivers is every driver whose source was read, in DPDK 23.11. One that is not here is refused.
//
// To add one, read these in its source:
//
//   - Does another thread of its own take or free buffers, in any of its modes? Then it may not.
//   - When does it take buffers? It may in receive and in the calls that eal.Hold covers, and in no send.
//   - Which does it free? In a send only sent ones, in a receive only what was in the receive ring, and each once.
//   - Has the card stopped writing when it says that it has? It resets the card, or the state of a queue that
//     did not stop shows it (see pio_stop). The Intel drivers up to 10G do not say when a reset failed. Only a
//     broken card does that, and nothing here would notice.
//   - Is it done with the mempool after close?
//   - How many buffers can it have beyond its ring? No more than driverAhead.
//   - How many packets can it be offered in one send? PacketBatch has to be right for it, see eal.TxBurstMost.
//   - When does it refill, and in which units does its card use a buffer? Those are refill and unit.
//
// burst is not from the source but measured.
//
// What it takes and frees, and when, is also checked as it runs, and ends the arena. That a card still writes after
// a stop is not seen.
var arenaDrivers = map[string]arenaDriver{
	// ixgbe and i40e refill after 32 in DPDK 23.11, and after 64 in 25.11.
	"net_ixgbe":        {refill: 64, unit: 1024},
	"net_ixgbe_vf":     {refill: 64, unit: 1024},
	"net_e1000_igb":    {refill: 32, unit: 1024},
	"net_e1000_igb_vf": {refill: 32, unit: 1024},
	// Their receive functions with vectors of 256 bits and more write into 8 buffers at a time. When there are none
	// for a refill they protect only 4, and may write into one that they handed out before.
	"net_i40e": {refill: 64, unit: 128, simd: 128},
	"net_ice":  {refill: 64, unit: 128, simd: 128},
	"net_null": {unit: 1},
	// Each card registers the memory for itself, and has nothing of it in the mempool or the mbufs, so cards can
	// share it. Where vectors are off its receive does not use them, but its stop reckons as if it had, and keeps
	// buffers.
	//
	// Asked for 32 packets at a time it is slower: whoever reads their headers next waits for them. On a ConnectX-6 Lx
	// in a machine with an EPYC 9254, a router's core forwarded packets of 64 bytes in 198 cycles with 16 at a time and
	// in 217 with 32. With 64 at a time it was slower still, and with 8 no faster.
	"mlx5_pci": {refill: 64, unit: 1, vectors: 128, least: 64, burst: 16},

	"net_igc":         {refused: "at the end of its send ring it reads beyond it, and may use a buffer again that is not sent"},
	"net_iavf":        {refused: "it says that it has stopped also when the card has not, and then the card may still write"},
	"net_virtio":      {refused: "when its guest has moved to another host, it takes a buffer on a thread of its own"},
	"net_virtio_user": {refused: "it closes without knowing that the other side has stopped writing"},
	"net_memif":       {refused: "when the other side goes away, it frees buffers on a thread of its own"},
	"net_bnxt":        {refused: ownThread},
	"net_netvsc":      {refused: ownThread},
	"net_af_xdp":      {refused: "it closes without giving back the buffers that it has to receive into"},
	"net_failsafe":    {refused: ownThread},
	"net_bonding":     {refused: "it changes the order of what it refuses"},
	"net_ring":        {refused: "it hands over the sender's buffers"},
}

// arenaVariant is nil if the driver may have an arena in the variant that DPDK chooses, and with these arguments.
func arenaVariant(driver, devargs string, simd, frameSize int) error {
	if most := arenaDrivers[driver].simd; most > 0 && simd > most {
		return fmt.Errorf("dpdk: %w: %s can use an arena only with vectors of %d bits or less: start DPDK with --force-max-simd-bitwidth=%d (WithEALArgs)",
			packetio.ErrUnsupported, driver, most, most)
	}
	if least := arenaDrivers[driver].vectors; simd < least && !withoutVectors(devargs) {
		return fmt.Errorf("dpdk: %w: %s can use an arena with vectors of less than %d bits only with the device argument rx_vec_en=0",
			packetio.ErrUnsupported, driver, least)
	}
	switch driver {
	case "mlx5_pci":
		if why := singlePages(devargs); why != "" {
			return fmt.Errorf("dpdk: %w: an arena needs its frames %d bytes further apart: %s", packetio.ErrUnsupported, strideGap, why)
		}
		return nil
	case "net_null":
	default:
		return nil
	}
	// It writes packets of the size it is told, whatever the MTU and the buffer are.
	for _, arg := range strings.Split(devargs, ",") {
		if value, ok := strings.CutPrefix(arg, "size="); ok {
			size, err := strconv.ParseUint(value, 0, 32)
			if most := newLayout(frameSize, true).MaxPacket(); err != nil || size > uint64(most) {
				return fmt.Errorf("dpdk: packets of %s bytes from %s, and frames of %d bytes have room for %d", value, driver, frameSize, most)
			}
		}
	}
	return nil
}

// vectorsFixed is nil if mlx5 does not receive with vectors, or not with those of the DPDK releases in which it writes
// into buffers that it has already delivered, once there were none to refill its ring. In a queue that copies nobody
// uses a buffer then. 23.11.4, 24.11.2 and 25.03 are the first ones with the fix.
func vectorsFixed(driver, devargs string, v [3]int) error {
	fixed := v[0] >= 25 || v[1] == 11 && (v[0] == 23 && v[2] >= 4 || v[0] == 24 && v[2] >= 2)
	if fixed || driver != "mlx5_pci" || withoutVectors(devargs) {
		return nil
	}
	return fmt.Errorf("dpdk: %w: mlx5 in DPDK %d.%02d.%d may write into packets that it has delivered; use 23.11.4, 24.11.2, 25.03 or a later "+
		"one of these, or the device argument rx_vec_en=0", packetio.ErrUnsupported, v[0], v[1], v[2])
}

// withoutVectors is whether the arguments tell mlx5 not to receive with vectors. The last one counts.
func withoutVectors(devargs string) (off bool) {
	for _, arg := range driverArgs(devargs) {
		if arg.key == "rx_vec_en" {
			off = arg.value == "0"
		}
	}
	return off
}

const ownThread = "it takes or frees buffers on a thread of its own"

// arenaRefused is why a driver may not have an arena, or empty.
func arenaRefused(driver string) string {
	d, known := arenaDrivers[driver]
	if !known {
		return "its source has not been read for this"
	}
	return d.refused
}
