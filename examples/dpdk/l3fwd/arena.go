//go:build linux && cgo && dpdk && (amd64 || arm64)

package main

import (
	"context"
	"fmt"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/atoonk/packetio"
	"github.com/atoonk/packetio/dpdk"
	"github.com/atoonk/packetio/examples/internal/affinity"
	"github.com/atoonk/packetio/examples/internal/forward"
)

// withArenas makes an arena for each worker, and has the device use them.
func withArenas(c config, noHuge int, opts []dpdk.Option) ([]*dpdk.Arena, []dpdk.Option, error) {
	var mem []dpdk.Option
	if noHuge > 0 {
		mem = append(mem, dpdk.WithoutHugePages(noHuge))
	}
	if c.frameSize > 0 {
		mem = append(mem, dpdk.WithFrameSize(c.frameSize))
	}
	// What the queues keep, and as much as a batch for the worker.
	frames := c.rxDepth + 64 + c.txPerWorker*(c.txDepth+64) + max(c.batch, dpdk.ReceiveBurst)
	var arenas []*dpdk.Arena
	var queues []dpdk.ArenaQueues
	for range c.queues {
		a, err := dpdk.NewArena(frames, -1, mem...)
		if err != nil {
			return arenas, nil, err
		}
		arenas = append(arenas, a)
		queues = append(queues, dpdk.ArenaQueues{Arena: a, Rx: 1, Tx: c.txPerWorker})
	}
	return arenas, append(opts, dpdk.WithArenas(queues...)), nil
}

// reportArenas says how many frames the send queues still have. The workers have stopped.
func reportArenas(dev *dpdk.Device) {
	n := 0
	for i := 0; dev.ArenaTx(i) != nil; i++ {
		n += dev.ArenaTx(i).NumInFlight()
	}
	if n > 0 {
		fmt.Printf("  %d frames still with the driver, which looks for sent ones when it is given more\n", n)
	}
}

// allowedCPUs are the processors this process may use. DPDK leaves the thread that starts it on one of them, and a pinned
// worker does the same to its own, so this is asked before either.
func allowedCPUs() (cpus []int, err error) {
	var set unix.CPUSet
	if err := unix.SchedGetaffinity(0, &set); err != nil {
		return nil, err
	}
	for cpu := 0; cpu < 8*int(unsafe.Sizeof(set)); cpu++ {
		if set.IsSet(cpu) {
			cpus = append(cpus, cpu)
		}
	}
	return cpus, nil
}

// arenaWorker is worker with its frames in an arena. What Receive returns is the worker's until Send takes it, and there
// is nothing to reclaim or to fill.
func arenaWorker(ctx context.Context, arena *dpdk.Arena, dev *dpdk.Device, index int, c config,
	fw *forwarder, cnt *counters) error {
	rx := dev.ArenaRx(index)
	txs := make([]*dpdk.ArenaTx, c.txPerWorker)
	for i := range txs {
		txs[i] = dev.ArenaTx(index*c.txPerWorker + i)
	}
	if !c.noAff {
		if err := affinity.Pin(c.cpus[index%len(c.cpus)]); err != nil {
			return err
		}
	}

	packets := arena.Packets()
	frames := make([]uint32, max(c.batch, dpdk.ReceiveBurst))
	out, drop := make([]uint32, 0, len(frames)), make([]uint32, 0, len(frames))
	next := 0
	for ctx.Err() == nil {
		n, _, err := rx.Receive(frames)
		if err != nil {
			return err
		}
		if n == 0 {
			continue
		}
		var dropped [forward.NumErrors]uint64
		out, drop = out[:0], drop[:0]
		for _, f := range frames[:n] {
			p := &packets[f]
			buf := arena.Frame(f)[p.Offset:]
			l3, dst, code := forward.Parse(buf[:p.Length], uint32(p.Options)&packetio.OptL3ChecksumOK != 0)
			adj := uint32(0)
			if code == forward.ErrNone {
				if adj = fw.fib.Lookup(dst); adj == 0 {
					code = forward.ErrNoRoute
				}
			}
			if code != forward.ErrNone {
				dropped[code]++
				drop = append(drop, f)
				continue
			}
			length := forward.Rewrite(buf, l3, &fw.adjs[adj])
			if length == 0 {
				drop = append(drop, f)
				continue
			}
			p.Length = uint16(length)
			out = append(out, f)
		}

		tx := txs[next]
		if next++; next == len(txs) {
			next = 0
		}
		left, sent := out, 0
		for len(left) > 0 {
			n, _, err := tx.Send(left)
			if err != nil {
				return err
			}
			if n == 0 {
				dropped[forward.ErrTxFull] += uint64(len(left))
				drop = append(drop, left...)
				break
			}
			left, sent = left[n:], sent+n
		}
		if err := arena.Release(drop); err != nil {
			return err
		}
		cnt.rx.Add(uint64(n))
		cnt.fwd.Add(uint64(sent))
		for i, n := range dropped {
			if n != 0 {
				cnt.drops[i].Add(n)
			}
		}
	}
	return nil
}
