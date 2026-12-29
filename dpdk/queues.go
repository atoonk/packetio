//go:build linux && cgo && dpdk && (amd64 || arm64)

package dpdk

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk/internal/eal"
	"github.com/atoonk/packetio/dpdk/internal/queue"
	"github.com/atoonk/packetio/internal/affinity"
	"github.com/atoonk/packetio/internal/batch"
	"github.com/atoonk/packetio/internal/pool"
)

// region is the frame memory, as packetio describes it.
//
// FrameSize is the distance between frames, not the packet area: the
// descriptors this backend hands out already start past the mbuf, and Writable
// runs from there to the end of the packet buffer. A caller who never looks
// below a descriptor's own address cannot reach anything the driver owns.
//
// Frame runs for every packet a program looks at, so what it needs is here and not
// behind the device. There is one per device, inside it: a small object of its own
// can start a page of memory, where many others compete for the same few places
// in the processor's cache. Close empties it.
type region struct {
	bytes   []byte
	spacing pool.Spacing
	usable  uint64 // bytes of a frame up to the end of its packet buffer
	frames  int
}

func (r *region) Bytes() []byte  { return r.bytes }
func (r *region) FrameSize() int { return int(r.spacing.Size()) }
func (r *region) NumFrames() int { return r.frames }

// Frame is the bytes a descriptor names, or nil when it names anything else.
func (r *region) Frame(d packetio.Desc) []byte {
	b := r.bytes
	if d.Addr >= uint64(len(b)) || d.Addr+uint64(d.Len) > uint64(len(b)) {
		return nil
	}
	return b[d.Addr : d.Addr+uint64(d.Len) : d.Addr+uint64(d.Len)]
}

// Writable is everything from a descriptor's address to the end of its packet
// buffer, and nil for one that names nothing in the region or lies past the end
// of a buffer, in the gap before the next frame.
func (r *region) Writable(d packetio.Desc) []byte {
	b := r.bytes
	if d.Addr >= uint64(len(b)) {
		return nil
	}
	end := r.spacing.Base(d.Addr) + r.usable
	if d.Addr >= end {
		return nil
	}
	return b[d.Addr:end:end]
}

var _ packetio.Region = (*region)(nil)

// TxQueue is one transmit queue.
//
// It is owned by one goroutine. Nothing here is synchronised except the closed
// flag, which exists so that Close may be called from another one.
type TxQueue struct {
	// One logical queue may drive several hardware send queues, each with
	// its own mempool over its own slice of the region. Transmit deals each
	// batch to one ring and advances; the driver frees every mbuf back to
	// the ring that sent it, so frame ownership stays provable per ring.
	qs    []*queue.Tx
	pools []*eal.Mempool
	next  int // the ring the next Transmit goes to

	// The ring Complete and Reclaim begin with. After a call that did all it was
	// asked to, the next begins one ring further on, or a busy ring would keep the
	// others waiting for ever.
	completeAt, reclaimAt int

	dev *Device

	index   int
	pinOnce sync.Once
	pinCPU  atomic.Int64
	pinErr  atomic.Pointer[error]
	closed  atomic.Bool
}

// Region is the frame memory this queue draws on, shared with every other queue
// of the device.
func (q *TxQueue) Region() packetio.Region { return &q.dev.view }

// Pin places the calling goroutine on a processor of its own and reports which,
// or -1 if the device was opened with WithoutAffinity. The packet path does it
// on first use.
func (q *TxQueue) Pin() (int, error) { return q.autoPin() }

// PinnedCPU is the processor this queue's worker was placed on, or -1.
func (q *TxQueue) PinnedCPU() int {
	if q.pinCPU.Load() == 0 {
		return -1
	}
	return int(q.pinCPU.Load()) - 1
}

func (q *TxQueue) autoPin() (int, error) {
	return pinOnce(&q.pinOnce, &q.pinCPU, &q.pinErr, q.dev.place)
}

// Alloc takes up to n frames from the free list of the ring the next
// Transmit will use, and no more than that ring has room for. The driver may
// still take fewer; the rest is the caller's to send again or to Free.
func (q *TxQueue) Alloc(n int) []packetio.Desc {
	if q.closed.Load() {
		return nil
	}
	q.autoPin()
	if len(q.qs) > 1 && q.qs[q.next].NumFreeFrames() == 0 {
		q.skipDry()
	}
	return q.qs[q.next].Alloc(n)
}

// skipDry makes a ring that has frames the next one, if there is one. A caller
// may allocate twice from one ring and send on two, so one can run dry while
// another has plenty. The next ring changes only with a batch, and the caller
// has none to send without frames.
func (q *TxQueue) skipDry() {
	at := q.next
	for range q.qs[1:] {
		if at++; at == len(q.qs) {
			at = 0
		}
		if t := q.qs[at]; t.NumFreeFrames() > 0 && t.NumFreeSlots() > 0 {
			q.next = at
			return
		}
	}
}

// Transmit hands descriptors to the driver and returns how many it took, always
// a prefix. Each batch goes to one ring; the next batch goes to the next.
//
// If the driver breaks the rules while it has the batch, that ring fails, and the count is of
// all frames it was offered: see [packetio.TxQueue]. If the ring had failed before, the
// count is zero and the frames are still the caller's. Other rings go on, so ask Err.
func (q *TxQueue) Transmit(descs []packetio.Desc) int {
	if q.closed.Load() {
		return 0
	}
	q.autoPin()
	n := q.qs[q.next].Transmit(descs)
	if q.next++; q.next == len(q.qs) {
		q.next = 0
	}
	return n
}

// Complete returns finished frames to the free lists they came from. A frame of
// another queue it holds until Reclaim, and counts all the same.
func (q *TxQueue) Complete(max int) int {
	total, at := 0, q.completeAt
	for i := 0; i < len(q.qs) && total < max; i++ {
		total += q.qs[at].Complete(max - total)
		if at++; at == len(q.qs) {
			at = 0
		}
	}
	if total >= max {
		q.completeAt = at
	}
	return total
}

// Reclaim hands finished frames to the caller instead, for frames that belong
// to a receive queue. What SendFunc sent goes back to the free list, and counts
// towards max. It works until the device is closed, also after Close.
//
// A hardware ring that has failed gives back only what was kept before: see Err.
func (q *TxQueue) Reclaim(max int, out []packetio.Desc) []packetio.Desc {
	at := q.reclaimAt
	for i := 0; i < len(q.qs) && max > 0; i++ {
		var n int
		out, n = q.qs[at].Reclaim(max, out)
		max -= n
		if at++; at == len(q.qs) {
			at = 0
		}
	}
	if max <= 0 {
		q.reclaimAt = at
	}
	return out
}

// TransmitOffload is Transmit with segmentation and checksum metadata for each
// frame, so the NIC computes the checksums and cuts a super-frame into
// MTU-sized segments. A zero Offload sends an ordinary frame.
//
// It implements [packetio.OffloadTransmitter]: it returns the accepted prefix,
// and an error naming the first descriptor whose Offload was refused --
// metadata that does not describe the packet it came with, or work this device
// was not opened for, which is [packetio.ErrUnsupported]. If the queue fails, the count is
// as for Transmit, and the error is what Err returns.
func (q *TxQueue) TransmitOffload(descs []packetio.Desc, offs []packetio.Offload) (int, error) {
	if q.closed.Load() {
		return 0, packetio.ErrClosed
	}
	if !q.dev.txChecksums {
		return 0, fmt.Errorf("%w: TransmitOffload needs WithChecksumOffload, and a device "+
			"that offers it", packetio.ErrUnsupported)
	}
	n, err := q.qs[q.next].TransmitOffload(descs, offs)
	if q.next++; q.next == len(q.qs) {
		q.next = 0
	}
	return n, err
}

// Free returns frames to the pool without transmitting them. Each frame goes
// back to the ring whose slice of the region it came from; one that belongs
// to none of them is handed to the first ring, whose pool refuses it and
// counts the refusal, which is more honest than dropping it silently.
func (q *TxQueue) Free(descs []packetio.Desc) {
	for i := range descs {
		owner := q.qs[0]
		for _, t := range q.qs {
			if t.Owns(descs[i].Addr) {
				owner = t
				break
			}
		}
		owner.Free(descs[i : i+1])
	}
}

// NumCompleted is how many finished frames Complete would deal with right now,
// without asking the driver. Those it already holds for Reclaim are not among
// them.
func (q *TxQueue) NumCompleted() int {
	n := 0
	for _, t := range q.qs {
		n += t.NumCompleted()
	}
	return n
}

// NumInFlight is how many frames were sent and not handed back yet, over every
// ring this queue drives: those the driver has, and those held for Reclaim.
func (q *TxQueue) NumInFlight() int {
	n := 0
	for _, t := range q.qs {
		n += t.NumInFlight()
	}
	return n
}

// NumFreeSlots is how many frames the next Transmit can offer to the driver,
// which may take fewer. For a ring the driver has filled that is one, because
// some drivers give finished frames back only when they are offered a packet. It is
// one ring's room, not the sum over every ring: a batch goes to one ring, so
// the sum would promise space no single call can use.
func (q *TxQueue) NumFreeSlots() int {
	if q.closed.Load() {
		return 0
	}
	return q.qs[q.next].NumFreeSlots()
}

// NumFreeFrames is how many frames are on this queue's free lists.
func (q *TxQueue) NumFreeFrames() int {
	n := 0
	for _, t := range q.qs {
		n += t.NumFreeFrames()
	}
	return n
}

// SendFunc is the whole transmit cycle in one call: reclaim, allocate, build,
// transmit.
func (q *TxQueue) SendFunc(count int, build func(i int, frame []byte) int) (int, error) {
	if q.closed.Load() {
		return 0, packetio.ErrClosed
	}
	q.autoPin()
	// The whole cycle runs against one ring, and the next call takes the
	// next ring: while one drains, the others have room, and the core has
	// time to fill them.
	t := q.qs[q.next]
	if q.next++; q.next == len(q.qs) {
		q.next = 0
	}
	n, err := t.SendFunc(count, build)
	// t has looked at what came back. build may have sent by the others.
	for _, other := range q.qs {
		if other != t {
			other.Look()
		}
	}
	return n, err
}

// TransmitFrom implements packetio.BatchTransmitter. Like SendFunc it runs against one
// ring, and the next call takes the next. Do not use it on a device opened with
// [WithChecksumOffload] yet: packets can go out with a wrong checksum, as described there.
func (q *TxQueue) TransmitFrom(mem []byte, from []packetio.Desc) (int, error) {
	if q.closed.Load() {
		return 0, packetio.ErrClosed
	}
	q.autoPin()
	t := q.qs[q.next]
	if q.next++; q.next == len(q.qs) {
		q.next = 0
	}
	return t.TransmitFrom(mem, from)
}

// Err reports that the queue is out of service, or nil. Safe to call from a
// monitoring goroutine while the queue's own goroutine drives it.
//
// Operational shortfalls never land here: a driver refuses what it cannot
// take and says so by taking less, and the counters name the reason. What
// does land here, and stays forever, is any event after which this backend
// can no longer prove where every frame is: the driver has broken a rule about who owns
// a buffer. The error says which. The hardware ring it happened on sends nothing more, but
// others behind the same queue may. Stop using the queue, close the device and open a new one.
//
// Nor does that ring give anything back: its driver may still use what it says is free.
// All frames it has, those of receive queues too, stay counted in NumInFlight until the
// device is closed.
//
// A driver can break the rules and not be noticed. If it frees one buffer twice and keeps
// another, the number of buffers is right, and one of them may then be used for two packets. A
// build with -tags packetio_checked finds this when sending, because it knows which buffers
// the driver has.
func (q *TxQueue) Err() error {
	if q.closed.Load() {
		return packetio.ErrClosed
	}
	q.overflowed()
	for _, t := range q.qs {
		if err := t.Dead(); err != nil {
			return err
		}
	}
	return nil
}

// overflowed looks whether the driver's frees did not fit a returned ring, and returns how
// many did not. The ring that is so has failed. The mempool is asked and not the ring,
// because another goroutine may be closing the device.
func (q *TxQueue) overflowed() (drops uint64) {
	for i, mp := range q.pools {
		if d := mp.Drops(); d > 0 {
			q.qs[i].Overflowed()
			drops += d
		}
	}
	return drops
}

// Stats reports what this queue has done. Safe to call from a monitoring
// goroutine while the queue's own goroutine drives it.
func (q *TxQueue) Stats() (packetio.TxStats, error) {
	var st packetio.TxStats
	var badDesc, foreign, badOffload, pokes, rejected, held, failed uint64
	drops := q.overflowed()
	for _, t := range q.qs {
		s := &t.Stats
		st.Packets += s.Packets.Load()
		st.Bytes += s.Bytes.Load()
		st.Completed += s.Completed.Load()
		st.Batches += s.Batches.Load()
		st.RingFull += s.RingFull.Load()
		st.PoolEmpty += s.PoolEmpty.Load()
		badDesc += s.BadDesc.Load()
		foreign += s.Foreign.Load()
		badOffload += s.BadOffload.Load()
		pokes += s.Pokes.Load()
		failed += t.Failures()
		rejected += t.PoolRejected()
		held += uint64(t.NumHeld())
	}
	st.Errors = badDesc + badOffload + failed // a foreign address is why a queue failed
	st.Backend = map[string]uint64{
		"in_flight": uint64(q.NumInFlight()),
		"rings":     uint64(len(q.qs)),
		// Frames of other queues that have been sent and wait for Reclaim.
		// They take up room in the ring, so a number that stays high means
		// that nobody calls it.
		"held": held,
		// Descriptors refused because they did not name bytes inside one
		// frame's packet area. Never non-zero without a bug above.
		"bad_desc": badDesc,
		// Times the driver was asked to look at its completions.
		"pokes": pokes,
		// Addresses the driver returned that this region does not contain,
		// and frees that did not fit the ring. Both must be zero.
		"foreign": foreign,
		// Offload metadata refused: it did not describe the packet it
		// came with, or asked for work this device does not do.
		"bad_offload":   badOffload,
		"mempool_drops": drops,
		"pool_rejected": rejected,
	}
	return st, nil
}

// Close stops the queue: it sends nothing more. Reclaim and Complete go on
// working until the device is closed, so that frames of other queues can still
// go home. Use Device.Close to shut down a whole device.
func (q *TxQueue) Close() error {
	q.closed.Store(true)
	return nil
}

// RxQueue is one receive queue.
type RxQueue struct {
	q    *queue.Rx
	dev  *Device
	pool *eal.Mempool

	index int

	// ringMu guards the question "may this goroutine still call the driver".
	// Close takes it, so a goroutine inside Poll has left the driver before
	// the port is stopped underneath it. It is not on the packet path: a
	// receiver that cares about cost calls Receive directly.
	ringMu sync.Mutex
	closed atomic.Bool

	// stash holds what a Poll took, so the packets it found are not lost. DPDK
	// has no way to ask whether a queue has something without taking it. It also
	// holds what is left of a burst when Receive was asked for less than one.
	stash []packetio.Desc

	// out is what Receive hands back when the packets came from the stash. It
	// is a second array rather than the stash itself so that both keep their
	// capacity: a receiver that waits with Poll takes most of its packets this
	// way, and handing the stash's own array out left every Poll that found a
	// packet growing a new one.
	out []packetio.Desc

	pinOnce sync.Once
	pinCPU  atomic.Int64
	pinErr  atomic.Pointer[error]
}

func wrapRx(d *Device, q *queue.Rx, pool *eal.Mempool, index int) *RxQueue {
	return &RxQueue{q: q, dev: d, pool: pool, index: index, stash: make([]packetio.Desc, 0, pollBatch)}
}

// Region is the frame memory this queue receives into.
func (q *RxQueue) Region() packetio.Region { return &q.dev.view }

// Pin places the calling goroutine on a processor of its own and reports which.
func (q *RxQueue) Pin() (int, error) { return q.autoPin() }

// PinnedCPU is the processor this queue's worker was placed on, or -1.
func (q *RxQueue) PinnedCPU() int {
	if q.pinCPU.Load() == 0 {
		return -1
	}
	return int(q.pinCPU.Load()) - 1
}

func (q *RxQueue) autoPin() (int, error) {
	return pinOnce(&q.pinOnce, &q.pinCPU, &q.pinErr, q.dev.place)
}

// Fill gives the driver up to n free frames to receive into.
//
// The driver takes them when it wants them, in bulks it chooses, and a bulk it
// cannot satisfy in full it does not take at all -- so keep the supply
// comfortably full rather than topping it up a frame at a time.
//
// Buffers that the driver has given back unused go to it again as well, all of them, on top
// of n. So a frame that Receive never returned goes back to the driver without your counting
// it, and those that you hold back stay out.
//
// The result is how many frames the driver got, but never more than n: what it got beyond n
// is not reported. With no free frame, and none given back unused, it is 0. Stats counts all
// of them, as Filled.
func (q *RxQueue) Fill(n int) int {
	if q.closed.Load() {
		return 0
	}
	q.autoPin()
	return q.q.Fill(n)
}

// Poll waits until at least one packet has arrived or timeout elapses.
//
// There is nothing to sleep on: no interrupt is armed for these queues, so
// waiting means looking, and what it finds it keeps for the next Receive
// because DPDK has no way to look without taking. Capabilities.BlockingPoll is
// false, which is the standing warning that a negative timeout burns a core.
//
// Once the queue is out of service and what it had received is handed over, Poll
// returns what Err does.
func (q *RxQueue) Poll(timeout time.Duration) (int, error) {
	if q.closed.Load() {
		return 0, packetio.ErrClosed
	}
	if len(q.stash) > 0 {
		return len(q.stash), nil
	}
	deadline := time.Now().Add(timeout)
	for {
		n, closed := q.pollOnce()
		if closed {
			return 0, packetio.ErrClosed
		}
		if n > 0 {
			return n, nil
		}
		// A queue that has failed will not receive again, and to a caller who
		// only waits that is a quiet link.
		if err := q.Err(); err != nil {
			return 0, err
		}
		if timeout == 0 || (timeout > 0 && !time.Now().Before(deadline)) {
			return 0, nil
		}
		// A negative timeout waits indefinitely, and there is nothing here to
		// sleep on, so this spins -- noticing a Close rather than spinning for
		// ever.
	}
}

// pollOnce looks at the driver under ringMu, so that Close cannot stop the port
// while the driver is being called.
func (q *RxQueue) pollOnce() (n int, closed bool) {
	q.ringMu.Lock()
	defer q.ringMu.Unlock()
	if q.closed.Load() {
		return 0, true
	}
	got := q.q.ReceiveApart(pollBatch)
	if len(got) > 0 {
		q.stash = append(q.stash, got...)
	}
	return len(q.stash), false
}

// pollBatch is how many packets one look takes. It is a batch rather than one
// so that a poll on a busy queue is not a pessimisation.
const pollBatch = 64

// Receive takes up to max received packets. The frames belong to the caller
// until Recycle. Those of a packet that the queue drops go back to the driver at once.
func (q *RxQueue) Receive(max int) []packetio.Desc {
	if q.closed.Load() || max <= 0 {
		return nil
	}
	q.autoPin()
	if len(q.stash) == 0 {
		if max >= smallestBurst {
			return q.q.Receive(max)
		}
		q.stash = append(q.stash, q.q.Receive(smallestBurst)...)
	}
	// What a Poll took comes first, or those packets would be lost. Copied out, so
	// the caller's slice is not the array the next Poll appends to, and what is
	// left moves to the front.
	n := min(max, len(q.stash))
	q.out = append(q.out[:0], q.stash[:n]...)
	q.stash = q.stash[:copy(q.stash, q.stash[n:])]
	return q.out
}

const smallestBurst = queue.SmallestBurst

// ReceiveInto copies waiting packets into the caller's memory, one for each entry
// of into. It implements [packetio.BatchReceiver].
func (q *RxQueue) ReceiveInto(mem []byte, into []packetio.Desc) (n, tooLong int, err error) {
	if q.closed.Load() {
		return 0, 0, packetio.ErrClosed
	}
	q.autoPin()
	if len(q.stash) == 0 && len(into) >= smallestBurst {
		return q.q.ReceiveInto(mem, into)
	}
	if err := batch.CheckInto(mem, into); err != nil {
		return 0, 0, err
	}
	// The packets that were taken before come first, and there may be more of them
	// than the caller wants now. As in Receive.
	if len(q.stash) == 0 && len(into) > 0 {
		q.stash = append(q.stash, q.q.ReceiveApart(smallestBurst)...)
	}
	k := min(len(into), len(q.stash))
	n, tooLong = q.q.CopyOut(mem, into, q.stash[:k])
	q.stash = q.stash[:copy(q.stash, q.stash[k:])]
	return n, tooLong, q.q.Dead()
}

// Recycle returns received frames to the pool.
func (q *RxQueue) Recycle(descs []packetio.Desc) { q.q.Recycle(descs) }

// NumFreeFillSlots is how many free frames Fill can give the driver now: those in the pool, or
// fewer if the supply has no room for all. Buffers that the driver has given back unused are
// not in it until they are taken back, and Fill gives them to the driver without being asked.
// It is zero once the queue has failed.
func (q *RxQueue) NumFreeFillSlots() int {
	if q.closed.Load() {
		return 0
	}
	return q.q.NumFreeFillSlots()
}

// NumReceived is how many packets are ready right now. DPDK has no way to ask
// without taking, so this takes them and keeps them for the next Receive.
func (q *RxQueue) NumReceived() int {
	if q.closed.Load() {
		return 0
	}
	n, _ := q.pollOnce()
	return n
}

// NumFreeFrames is how many frames are on this queue's free list.
func (q *RxQueue) NumFreeFrames() int { return q.q.NumFreeFrames() }

// NumOutstanding is how many frames the driver currently holds.
func (q *RxQueue) NumOutstanding() int { return q.q.NumOutstanding() }

// Err reports that the queue is out of service, or nil. See TxQueue.Err for
// what ends up here and why it is permanent. Safe to call from a monitoring
// goroutine while the queue's own goroutine drives it.
func (q *RxQueue) Err() error {
	if q.closed.Load() {
		return packetio.ErrClosed
	}
	q.overflowed()
	return q.q.Dead()
}

// overflowed is as for a TxQueue.
func (q *RxQueue) overflowed() uint64 {
	drops := q.pool.Drops()
	if drops > 0 {
		q.q.Overflowed()
	}
	return drops
}

// Stats reports what this queue has done. Safe to call from a monitoring
// goroutine while the queue's own goroutine drives it.
func (q *RxQueue) Stats() (packetio.RxStats, error) {
	drops := q.overflowed()
	s := &q.q.Stats
	chained, badLen, foreign := s.Chained.Load(), s.BadLen.Load(), s.Foreign.Load()
	errs := chained + badLen + foreign
	if foreign == 0 { // or that is the failure
		errs += q.q.Failures()
	}
	return packetio.RxStats{
		Packets:   s.Packets.Load(),
		Bytes:     s.Bytes.Load(),
		Filled:    s.Filled.Load(),
		Batches:   s.Batches.Load(),
		PoolEmpty: s.PoolEmpty.Load(),
		Errors:    errs,
		Backend: map[string]uint64{
			"outstanding": uint64(q.q.NumOutstanding()),
			// Packets the driver reported as spanning several buffers, which
			// this backend refuses.
			"chained": chained,
			// Lengths the driver reported that do not fit their frame. A
			// separate count from chained: the causes differ, and one
			// counter named after only one of them sends the reader to the
			// wrong place.
			"bad_len": badLen,
			// Buffers that are not this queue's, or whose packet is in other memory.
			// The queue has failed.
			"foreign": foreign,
			// Packets ReceiveInto dropped because the caller's entry had no
			// room for them. They are in Packets and Bytes.
			"too_long": s.TooLong.Load(),
			// Bulk gets the driver could not satisfy: the supply ran dry, and
			// packets were dropped for want of a buffer.
			"supply_empty":  q.pool.Empty(),
			"mempool_drops": drops,
			"pool_rejected": q.q.PoolRejected(),
		},
	}, nil
}

// Close releases the queue.
func (q *RxQueue) Close() error {
	q.shut()
	return nil
}

// shut stops the queue and waits for any poller to leave the driver.
func (q *RxQueue) shut() {
	if q.closed.Swap(true) {
		return
	}
	q.ringMu.Lock()
	defer q.ringMu.Unlock()
	q.q.Close()
}

// pinOnce places a worker the first time its queue is driven.
func pinOnce(once *sync.Once, cpu *atomic.Int64, errp *atomic.Pointer[error], p *affinity.Placement) (int, error) {
	once.Do(func() {
		c, err := p.Pin()
		if err != nil {
			err = fmt.Errorf("dpdk: %w", err)
			errp.Store(&err)
			return
		}
		if c >= 0 {
			cpu.Store(int64(c) + 1)
		}
	})
	if e := errp.Load(); e != nil {
		return -1, *e
	}
	if cpu.Load() == 0 {
		return -1, nil
	}
	return int(cpu.Load()) - 1, nil
}

var (
	_ packetio.TxQueue            = (*TxQueue)(nil)
	_ packetio.RxQueue            = (*RxQueue)(nil)
	_ packetio.OffloadTransmitter = (*TxQueue)(nil)
	_ packetio.BatchReceiver      = (*RxQueue)(nil)
	_ packetio.BatchTransmitter   = (*TxQueue)(nil)
)
