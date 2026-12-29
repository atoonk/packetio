package queue

import (
	"fmt"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk/internal/count"
	"github.com/atoonk/packetio/internal/batch"
)

// ReceiveInto copies waiting packets into mem, as packetio.BatchReceiver describes,
// except that it does not know of packets this queue has given out already. If the
// caller keeps some, as after Poll, those come first, with CopyOut.
//
// In an ordinary batch the buffers never come here: C puts them back into the supply,
// where they still count as the driver's.
func (q *Rx) ReceiveInto(mem []byte, into []packetio.Desc) (n, tooLong int, err error) {
	if q.closed.Load() {
		return 0, 0, packetio.ErrClosed
	}
	// In an ordinary batch there are no frames to give the driver, and C checks the entries.
	// Otherwise they are checked before it gets any: with a bad one nothing happens.
	if q.pool.Len() != 0 || q.cfg.Returned.Len() != 0 {
		if err := batch.CheckInto(mem, into); err != nil {
			return 0, 0, err
		}
		q.Refill()
	}
	if q.failed() || len(into) == 0 {
		if err := batch.CheckInto(mem, into); err != nil {
			return 0, 0, err
		}
		return 0, 0, q.Dead()
	}
	burst := q.burst[:wholeGroups(min(len(into), len(q.burst)))]
	var r count.Into
	if q.cfg.Into != nil {
		r = q.cfg.Into.CopyBurst(mem, into, burst, q.NumOutstanding())
	} else {
		r = q.takeBurst(mem, into, burst)
	}
	switch {
	case r.Bad:
		err := batch.CheckInto(mem, into)
		if err == nil {
			q.fail(errRefused)
			err = q.Dead()
		}
		return 0, 0, err
	case r.TooMany:
		q.gaveTooMany()
	case r.Excess:
		if !q.failed() { // an overflow of the returned ring says more
			q.fail(errGaveMore)
		}
	case r.Seen < r.Got:
		q.copyRest(mem, into, &r)
	default:
		if r.Got > 0 {
			q.Stats.Filled.Add(uint64(r.Got))
		}
		if q.cfg.Returned.Len() != 0 {
			q.giveBack(0)
		}
	}
	if got := r.N + r.TooLong; got > 0 {
		q.Stats.Packets.Add(uint64(got))
		q.Stats.Bytes.Add(r.Bytes)
		q.Stats.Batches.Add(1)
		if r.TooLong > 0 {
			q.Stats.TooLong.Add(uint64(r.TooLong))
		}
	}
	return r.N, r.TooLong, q.state()
}

// takeBurst is what an IntoReceiver does, for a driver without one. It checks the entries
// and takes packets from the driver, but copies none: they are left to copyRest.
func (q *Rx) takeBurst(mem []byte, into []packetio.Desc, burst []uint64) (r count.Into) {
	if batch.CheckInto(mem, into) != nil {
		return count.Into{Bad: true}
	}
	for r.Got < len(burst) {
		want := min(len(burst)-r.Got, driverBurst)
		k := q.cfg.PMD.RxBurst(burst[r.Got : r.Got+want])
		if k < 0 || k > want {
			return count.Into{TooMany: true}
		}
		if r.Got += k; k < want {
			break
		}
	}
	return r
}

// driverBurst is PIO_DRIVER_BURST.
const driverBurst = 32

// SmallestBurst is the least a driver is asked for. The vector ones receive in groups of 4 or
// 8, and give nothing to a caller who wants less than a group, however many packets wait.
const SmallestBurst = 8

// wholeGroups is n without what 8 does not divide, because rte_ethdev.h says that not every
// driver works otherwise. The packets that are left out wait for the next call. A caller who
// wants fewer than SmallestBurst asks for that and keeps the rest.
func wholeGroups(n int) int {
	if n > SmallestBurst {
		n &^= SmallestBurst - 1
	}
	return n
}

// copyRest deals with the packets that C did not, in order, and gives all the buffers of the
// burst back to the driver: C has not given back any, because it does not know how many there
// are in a chain. If they are more than the driver can have had, none is touched, and what C
// has copied does not count.
func (q *Rx) copyRest(mem []byte, into []packetio.Desc, r *count.Into) {
	good := q.enough(0, q.burst[:r.Got])
	if good && q.cfg.Supply.Room() < r.Seen {
		q.fail(errGaveMore)
		good = false
	}
	if !good {
		*r = count.Into{}
		return
	}
	q.cfg.Supply.Push(q.burst[:r.Seen])
	q.Stats.Filled.Add(uint64(r.Seen))
	taken := 0
	for _, va := range q.burst[r.Seen:r.Got] {
		d, frames, ok := q.describe(va)
		taken += frames
		if !ok {
			continue
		}
		r.Bytes += uint64(d.Len)
		q.copyOne(mem, into, d, &r.N, &r.TooLong)
		q.pool.Push(q.frameOf(d.Addr))
	}
	q.outstanding.Add(-int64(taken))
	q.Refill()
}

func (q *Rx) notOurs(va uint64) {
	q.Stats.Foreign.Add(1)
	q.fail(fmt.Errorf("the driver gave back address %#x, which is not one of this queue's buffers%s", va, orTwoUsers))
}

// copyOne copies a packet to the entry that is next, or drops it.
func (q *Rx) copyOne(mem []byte, into []packetio.Desc, d packetio.Desc, n, tooLong *int) {
	to := &into[*n]
	if d.Len > to.Len {
		*tooLong++
		return
	}
	copy(mem[to.Addr:][:d.Len], q.region[d.Addr:])
	to.Len, to.Options = d.Len, d.Options
	*n++
}

// CopyOut copies packets that Receive returned earlier into mem, gives their frames
// back, and refills the supply. There are no more of them than entries, and the
// entries have been checked. Receive has counted the packets.
func (q *Rx) CopyOut(mem []byte, into, descs []packetio.Desc) (n, tooLong int) {
	for _, d := range descs {
		if !q.Owns(d.Addr) {
			q.notOurs(q.cfg.RegionVA + d.Addr)
			continue
		}
		q.copyOne(mem, into, d, &n, &tooLong)
	}
	if tooLong > 0 {
		q.Stats.TooLong.Add(uint64(tooLong))
	}
	q.Recycle(descs)
	q.Refill()
	return n, tooLong
}

// giveBack gives the driver again what it has returned unused, and the buffers of the packets
// that the queue has just dropped, which are free.
//
// The rule is that a frame the caller never saw goes back to the driver without the caller:
// those of a dropped packet at once, and those that the driver did not use at the next Fill,
// or before that when a call brings nothing. If they stayed free the caller would not know,
// and the driver would have fewer and fewer. Some take many at a time or none, so with fewer
// the queue stops: net_memif takes 32, unless its packet buffers are larger than the room in a
// frame, and net_vhost with a packed ring as many as it is asked for, up to 32. The frames
// that are free because the caller recycled them or never gave them away stay free until Fill.
// Only ReceiveInto, whose caller need not call Fill, gives the driver these as well.
func (q *Rx) giveBack(dropped int) {
	if dropped > 0 || q.cfg.Returned.Len() != 0 {
		q.Fill(dropped)
	}
}

// Refill gives the driver every frame there is: those it returned unused, and the
// free ones. While only ReceiveInto is used there are none.
func (q *Rx) Refill() {
	if q.closed.Load() {
		return
	}
	if n := q.pool.Len(); n != 0 || q.cfg.Returned.Len() != 0 {
		q.Fill(n)
	}
}
