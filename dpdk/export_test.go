//go:build linux && cgo && dpdk && (amd64 || arm64)

package dpdk

import (
	"reflect"
	"runtime"
	"testing"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk/internal/count"
	"github.com/atoonk/packetio/dpdk/internal/eal"
	"github.com/atoonk/packetio/dpdk/internal/mbuf"
	"github.com/atoonk/packetio/dpdk/internal/queue"
)

// FailAt has Open ask fail before each step that has to do with the layout, and
// treat an error from it as the step's own, until the test ends.
func FailAt(t *testing.T, fail func(step string, stride int) error) {
	failAtHook = fail
	t.Cleanup(func() { failAtHook = nil })
}

// OccupyRegion takes the name of a port's frame memory, so that Open cannot have
// it until the result is called.
func OccupyRegion(port int) (free func() error, err error) {
	r, err := eal.ReserveRegion(regionName(eal.Port(port)), 4096, 64, -1)
	if err != nil {
		return nil, err
	}
	return r.Free, nil
}

// LayoutReason is layoutReason.
func LayoutReason(arch, driver string, iovaMode int) string {
	return layoutReason(arch, driver, iovaMode)
}

// PlainReason is why d may not have the spread layout, or empty if it may.
func PlainReason(d *Device) string {
	return layoutReason(runtime.GOARCH, d.info.Driver, eal.IOVAMode())
}

// Where the packet buffer and the packet start in a frame, on this platform.
var (
	BufferStart = mempoolHeader + mbuf.Size
	DataStart   = BufferStart + mbuf.Headroom
)

// Divide is how a device of these queues, all of depth one,
// divides this many frames: the name, first frame and count of every share.
func Divide(frames, txQueues, rings, rxQueues int) (names []string, runs [][2]int) {
	cfg := defaults()
	cfg.rxQueues, cfg.txDepth, cfg.rxDepth = rxQueues, 1, 1
	WithFrames(frames)(&cfg)
	_, counts, err := shareFrames(cfg, txQueues*rings)
	if err != nil {
		panic(err)
	}
	for _, s := range divide(0, counts, txQueues*rings, rings, cfg.txDepth) {
		names = append(names, s.name)
		runs = append(runs, [2]int{s.first, s.frames})
	}
	return names, runs
}

// HardwareQueues is what is behind each logical queue, in the order of the
// hardware's queue numbers.
func HardwareQueues(d *Device) (tx []*queue.Tx, rx []*queue.Rx) {
	for _, q := range d.tx {
		tx = append(tx, q.qs...)
	}
	for _, q := range d.rx {
		rx = append(rx, q.q)
	}
	return tx, rx
}

// HasC reports whether a queue.Tx was given a Sender and a Copier, or a queue.Rx both a
// Receiver and an IntoReceiver.
func HasC(q any) bool {
	cfg := reflect.ValueOf(q).Elem().FieldByName("cfg")
	return !cfg.FieldByName("Sender").IsNil() && !cfg.FieldByName("Copier").IsNil() || !cfg.FieldByName("Receiver").IsNil() && !cfg.FieldByName("Into").IsNil()
}

// Shared reports whether a queue.Tx no longer lets C take the frames the driver frees.
func Shared(q *queue.Tx) bool { return reflect.ValueOf(q).Elem().FieldByName("shared").Bool() }

// CountReused counts the frames that C has taken for q from those the driver freed. Without
// C taking any, every packet still goes out, only slower.
func CountReused(q *queue.Tx) *int {
	f := reflect.ValueOf(q).Elem().FieldByName("cfg").FieldByName("Copier")
	copier := (*queue.Copier)(f.Addr().UnsafePointer())
	c := &countingCopier{Copier: *copier}
	*copier = c
	return &c.reused
}

type countingCopier struct {
	queue.Copier
	reused int
}

func (c *countingCopier) CopyFrames(mem []byte, from []packetio.Desc, reuse int, frames, scratch []uint64, n *count.Tx) (valid, sent int, fault count.Fault, ok bool) {
	valid, sent, fault, ok = c.Copier.CopyFrames(mem, from, reuse, frames, scratch, n)
	if ok {
		c.reused += reuse
	}
	return valid, sent, fault, ok
}

// OwnMbufs is where C believes the mbufs of a queue.Tx to be, as an offset in the region
// and a length, and what the queue has.
func OwnMbufs(d *Device, q *queue.Tx) (inC, want [2]uint64) {
	cfg := reflect.ValueOf(q).Elem().FieldByName("cfg")
	c := cfg.FieldByName("Copier").Elem().Elem().FieldByName("c")
	stride := int(d.layout.Stride)
	return [2]uint64{c.FieldByName("own").Uint() - d.region.VA, c.FieldByName("starts").FieldByName("n").Uint() * uint64(stride)},
		[2]uint64{uint64(d.layout.MbufOffset(int(cfg.FieldByName("FirstFrame").Int()) * stride)), uint64(int(cfg.FieldByName("Frames").Int()) * stride)}
}

// BreakRx has the driver give back a buffer that is not from this device, after
// which the queue is out of service. It takes effect at the next Fill.
func BreakRx(q *RxQueue) { q.pool.Returned.PushOne(1) }

// OwnFrames is the memory that the C halves of ReceiveInto and Receive take buffers
// from, as an offset in the region and a length, and what a queue.Rx has.
func OwnFrames(d *Device, q *queue.Rx) (into, receive, want [2]uint64) {
	cfg := reflect.ValueOf(q).Elem().FieldByName("cfg")
	in := func(what string) reflect.Value { return cfg.FieldByName(what).Elem().Elem().FieldByName("c") }
	stride := int64(d.layout.Stride)
	own := func(c reflect.Value) [2]uint64 {
		f := c.FieldByName("f")
		size := f.FieldByName("region_len").Uint()
		if s := c.FieldByName("starts"); s.IsValid() { // what ReceiveInto goes by
			size = s.FieldByName("n").Uint() * uint64(stride)
		}
		return [2]uint64{f.FieldByName("region").Uint() - d.region.VA, size}
	}
	want = [2]uint64{uint64(cfg.FieldByName("FirstFrame").Int() * stride), uint64(cfg.FieldByName("Frames").Int() * stride)}
	receive = own(in("Receiver"))
	if in("Receiver").FieldByName("first").Uint() != receive[0] {
		receive[0] = ^uint64(0)
	}
	return own(in("Into")), receive, want
}

// SinglePages is singlePages.
func SinglePages(devargs string) string { return singlePages(devargs) }

// ShareStarts is the address at which the frames of each hardware queue begin.
func ShareStarts(d *Device) []uint64 {
	var at []uint64
	for _, s := range d.shares {
		at = append(at, d.region.VA+uint64(s.first*d.layout.Stride))
	}
	return at
}

// Apart is apart, for queues with these numbers of frames.
func Apart(counts []int, base, stride, huge uint64) error {
	var shares []share
	first := 0
	for _, n := range counts {
		shares = append(shares, share{first: first, frames: n})
		first += n
	}
	return apart(shares, &eal.Region{VA: base, PageSize: huge}, stride)
}

// RegistersQueues is registersQueues.
func RegistersQueues(driver string) bool { return registersQueues(driver) }

// SetRegistersQueues has every driver count as one that registers each queue's memory
// separately, or as one that does not, until the test ends.
func SetRegistersQueues(t *testing.T, does bool) {
	was := registersQueues
	registersQueues = func(string) bool { return does }
	t.Cleanup(func() { registersQueues = was })
}

// WholeMemory has these arguments count as those of wholeMemory, until the test ends.
func WholeMemory(t *testing.T, args ...string) {
	was := wholeMemory
	wholeMemory = args
	t.Cleanup(func() { wholeMemory = was })
}

// Probe brings up a device without opening it, as WithEALArgs can.
func Probe(devargs string) error {
	_, err := eal.Probe(devargs)
	return err
}
