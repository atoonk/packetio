//go:build linux && cgo && dpdk && (amd64 || arm64)

package dpdk

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/atoonk/packetio/dpdk/internal/eal"
	"github.com/atoonk/packetio/dpdk/internal/mbuf"
	"github.com/atoonk/packetio/internal/pool"
)

// The frames of a device have one of two layouts. In the plain one the stride,
// the distance from one frame to the next, is the frame size. In the spread one
// it is strideGap more. What is in a frame is the same in both.
//
// A device is spread unless layoutReason says why not. From there two things lead
// back to the plain layout: buildMemory, when the memory or a mempool cannot be had
// or does not check out, or the queues' frames are not apart, and Open, when the driver
// refuses a queue (spreadRefused).

// strideGap is what the spread layout adds to each frame: one cache line, which
// makes the distance between frames an odd number of them. VPP does the same
// with its buffers.
const strideGap = 64

// pageSize is that of amd64, the only processor frames are spread on.
const pageSize = 4096

// layoutReason says why a device keeps its frames a power of two apart, or
// nothing if they may be spread.
//
// Spread frames cross pages, so the NIC has to see the region as one run of
// addresses. It does where the device uses virtual I/O addresses (IOVA VA). With
// physical ones (IOVA PA) the pages of the region can be anywhere.
func layoutReason(arch, driver string, iovaMode int) string {
	switch {
	case iovaMode == eal.IOVAPhysical:
		return "the device uses physical I/O addresses (IOVA PA), and there a frame cannot cross a page"
	case iovaMode != eal.IOVAVirtual:
		return "DPDK does not say which I/O addresses the device uses, and with physical ones a frame cannot cross a page"
	case driver == "net_af_xdp":
		return "net_af_xdp makes the distance the kernel's chunk size, which is at most a page, and smaller ones are not yet tried"
	case strings.HasPrefix(driver, "mlx5"), strings.HasPrefix(driver, "net_mlx"):
		return "not yet tried on a Mellanox card"
	case arch != "amd64":
		return "not yet tried on " + arch
	}
	return ""
}

// wholeMemory are the arguments of mlx5 without which it may register single pages with
// the card.
var wholeMemory = []string{"mr_ext_memseg_en", "mr_mempool_reg_en"}

// singlePages says why the frames of a device probed with these arguments may not be
// spread, or nothing: a frame cannot cross a page that is registered by itself.
func singlePages(devargs string) string {
	for _, arg := range driverArgs(devargs) {
		if !slices.Contains(wholeMemory, arg.key) {
			continue
		}
		if n, err := strconv.ParseInt(arg.value, 0, 64); err != nil || n == 0 {
			return arg.key + "=" + arg.value + " may make the driver register single pages, and there a frame cannot cross a page"
		}
	}
	return ""
}

// newLayout is where things sit in a frame of frameSize usable bytes.
func newLayout(frameSize int, spread bool) mbuf.Layout {
	l := mbuf.Layout{
		FrameSize: frameSize,
		Stride:    frameSize,
		ObjHeader: mempoolHeader,
		MbufSize:  mbuf.Size,
		Headroom:  mbuf.Headroom,
	}
	if spread {
		l.Stride += strideGap
	}
	return l
}

// share is one hardware queue's run of frames, and the mempool over it.
type share struct {
	name   string
	first  int
	frames int
	ring   int // places in the ring its frames come back through
	pool   *eal.Mempool
}

// divide gives each hardware queue, transmit rings first, a disjoint run of
// frames, so no two free lists can ever name the same frame. counts is from
// shareFrames, and leaves no frame without an owner.
func divide(port eal.Port, counts []int, txRings, ringsPerQueue, txDepth int) []share {
	shares := make([]share, len(counts))
	first := 0
	for i, n := range counts {
		s := share{first: first, frames: n, ring: ringSize(n)}
		if i < txRings {
			s.name = fmt.Sprintf("piotx%d_%d_%d", port, i/ringsPerQueue, i%ringsPerQueue)
			s.ring = ringSize(max(n, 2*txDepth))
		} else {
			s.name = fmt.Sprintf("piorx%d_%d", port, i-txRings)
		}
		shares[i] = s
		first += n
	}
	return shares
}

// registersQueues reports whether a driver may register each queue's memory with the card
// separately: mlx5, and those that can have it behind them.
var registersQueues = func(driver string) bool {
	switch driver {
	case "net_bonding", "net_failsafe", "net_netvsc":
		return true
	}
	return strings.HasPrefix(driver, "mlx5")
}

// apart is an error if a driver that registers each queue's memory with the card
// separately could send a frame with the wrong registration.
//
// mlx5 does so, in whole pages, and for a mempool that lies in one hugepage it registers
// all of that page. It looks up a packet's registration by the address of its buffer. In
// memory that two registrations cover, it may find the other queue's. If the frame then
// goes on beyond the end of that one, the card cannot read the rest, and the driver
// starts the send queue over: on a ConnectX-6 Lx that lost 1023 packets, a whole ring.
// Frames that are not spread never cross the end of such a piece.
func apart(shares []share, r *eal.Region, stride uint64) error {
	base, huge := r.VA, r.PageSize
	for _, s := range shares {
		first := base + uint64(s.first)*stride
		after := first + uint64(s.frames)*stride
		end := (after + pageSize - 1) / pageSize * pageSize
		if page := first / huge * huge; after < page+huge {
			end = page + huge
		}
		// The frame that end is in belongs to another queue, if there is one.
		at := (end - base) / stride
		buffer := base + at*stride + uint64(mempoolHeader+mbuf.Size)
		if last := shares[len(shares)-1]; end > after && at < uint64(last.first+last.frames) && buffer < end {
			return fmt.Errorf("frames of two queues share memory that the driver registers for both; more frames " +
				"(WithFrames) or deeper queues can change that")
		}
	}
	return nil
}

// spreadDevices is how many open devices of this process are spread. They may have
// taken the memory that another one lacks.
var spreadDevices atomic.Int32

// buildMemory reserves the region and builds and checks every queue's mempool
// over it. It needs nothing of the port but its memory node, so all that can go
// wrong with the layout goes wrong before any queue exists, and nothing has to
// be undone but memory. That makes a second try with the plain layout cheap.
func (d *Device) buildMemory() error {
	reason := d.plainReason
	if reason == "" {
		err := d.buildLayout(newLayout(d.cfg.frameSize, true))
		if err == nil {
			d.spread = true
			spreadDevices.Add(1)
			return nil
		}
		reason = eal.Reason(err)
	}
	if err := d.buildLayout(newLayout(d.cfg.frameSize, false)); err != nil {
		if spreadDevices.Load() > 0 {
			return fmt.Errorf("%w. Other open devices have their frames 64 bytes further apart, which takes "+
				"more memory: reserve more, or open every device with WithPowerOfTwoFrames", err)
		}
		return err
	}
	d.info.StrideReason = reason
	return nil
}

func (d *Device) buildLayout(l mbuf.Layout) (err error) {
	defer func() {
		if err != nil {
			d.freeMemory()
		}
	}()
	if err := l.Validate(); err != nil {
		return err
	}
	if err := failAt("reserve", l.Stride); err != nil {
		return err
	}
	// Aligned to the usable size, a power of two, whatever the stride, and to a page.
	d.region, err = eal.ReserveRegion(regionName(d.port), d.cfg.frames*l.Stride, max(l.FrameSize, pageSize), d.info.Socket)
	if err != nil {
		return err
	}
	if l.Stride != l.FrameSize && registersQueues(d.info.Driver) {
		if err := apart(d.shares, d.region, uint64(l.Stride)); err != nil {
			return err
		}
	}
	for i := range d.shares {
		s := &d.shares[i]
		if err := failAt(s.name, l.Stride); err != nil {
			return err
		}
		s.pool, err = eal.NewMempool(s.name, d.region, l, s.first, s.frames, s.ring, d.info.Socket)
		if err != nil {
			return err
		}
	}
	d.layout = l
	d.view = region{d.region.Bytes, pool.NewSpacing(l.Stride), uint64(l.FrameSize), d.cfg.frames}
	d.info.RegionVA = d.region.VA
	d.info.Stride = l.Stride
	return nil
}

// freeMemory gives back the mempools and the region, and is safe to repeat. The
// region stays where it is, empty: a closed queue may still be asked for it.
func (d *Device) freeMemory() error {
	if d.spread {
		d.spread = false
		spreadDevices.Add(-1)
	}
	for i := range d.shares {
		d.shares[i].pool.Free()
		d.shares[i].pool = nil
	}
	d.view.bytes = nil
	return d.region.Free()
}

// spreadRefused is a queue the driver would not set up over spread frames. The
// driver may have had another reason, so it is tried once more with plain ones.
type spreadRefused struct{ error }

func (e spreadRefused) Unwrap() error { return e.error }

// failAt lets a test make one step of Open fail for one layout. Only this
// package's tests set the hook.
var failAtHook func(step string, stride int) error

func failAt(step string, stride int) error {
	if failAtHook == nil {
		return nil
	}
	return failAtHook(step, stride)
}
