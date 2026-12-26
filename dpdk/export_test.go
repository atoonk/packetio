//go:build linux && cgo && dpdk && (amd64 || arm64)

package dpdk

import (
	"reflect"
	"runtime"
	"testing"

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

// HasC reports whether a queue.Tx was given a Sender, or a queue.Rx a Receiver.
func HasC(q any) bool {
	cfg := reflect.ValueOf(q).Elem().FieldByName("cfg")
	return !cfg.FieldByName("Sender").IsNil() || !cfg.FieldByName("Receiver").IsNil()
}

// BreakRx has the driver give back a buffer that is not from this device, after
// which the queue is out of service. It takes effect at the next Fill.
func BreakRx(q *RxQueue) { q.pool.Returned.PushOne(1) }
