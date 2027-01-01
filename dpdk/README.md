# dpdk - a poll-mode driver in your process

The portable fast backend. Where mlx5 needs a ConnectX and AF_XDP needs the
kernel in the path, this needs only a DPDK poll-mode driver - Intel, Broadcom,
virtio, and the same ConnectX - at the cost of a build that links against DPDK
and a machine set up for it.

It is not a DPDK application. The workers are ordinary Go goroutines, not
lcores, and packetio's frame region *is* the driver's mempool through a custom
mempool operator, so nothing is copied and no mbuf is allocated per packet. The
packet path crosses into C three times per *batch* - one burst each way, plus a
poke when a transmit queue goes idle. At a batch of 64 that is under a
nanosecond per packet.

On why this backend exists and how it measures against the other three:
[Four ways to do super fast packet processing in Go](https://toonk.io/packetio/).

## What you need

- **amd64 or arm64.** The build tag says `(amd64 || arm64)`. The cgo layer
  reads the mbuf layout out of the headers on the machine doing the build and
  a test checks every offset, so a layout that differs is a failing test rather
  than a packet path writing into the wrong field.
- **DPDK 23.11 or later.** To build: `apt install libdpdk-dev` on Ubuntu 24.04.
  To *run* a binary built elsewhere: `apt install dpdk`, which is where the
  `librte_*` libraries live. The poll-mode drivers are plugins loaded at
  startup, so installing the package is enough and there is nothing to compile.
- A **`-tags dpdk` build**.
- Root, or `CAP_NET_RAW` + `CAP_IPC_LOCK` and access to `/dev/vfio`.

```bash
go build -tags dpdk ./...
```

Everything else depends on **which kind of device you have**, and the difference
is bigger than the usual DPDK instructions suggest.

### A ConnectX (mlx5), or any bifurcated card

Nothing. No hugepages, no `dpdk-devbind.py`, no kernel command line, no reboot.
The kernel keeps the interface and the card serves both of you.

```bash
sudo go run -tags dpdk ./examples/dpdk/info -i 0000:c1:00.1
```

### An Intel, Broadcom or virtio card - the exclusive path

This is the DPDK you have read about. The device leaves the kernel entirely.

```bash
ls /sys/class/iommu/                      # must not be empty; if it is, enable
                                          # IOMMU in BIOS + kernel cmdline, or
                                          # see EC2.md: no IOMMU is normal there
sudo sysctl -w vm.nr_hugepages=64         # ~128 MB is plenty
sudo modprobe vfio-pci
sudo ip link set eno2 down
sudo dpdk-devbind.py --bind=vfio-pci 0000:01:00.0
```

**`eno2` is now gone** - no `ip addr`, no `tcpdump`, no SSH on that port. To
give it back:

```bash
sudo dpdk-devbind.py --bind=ixgbe 0000:01:00.0   # the card's kernel driver
sudo ip link set eno2 up
sudo sysctl -w vm.nr_hugepages=0
```

10GBASE-T takes ~20 seconds to re-negotiate link after rebinding. Wait before
you trust a `ping`.

`dpdk-devbind.py --status` lists devices and their drivers. `Capabilities()
.KernelCoexistence` tells your program which world it is in.

### EC2, or anything else without an IOMMU

The exclusive path with `vfio-pci` in no-IOMMU mode, physical addressing and
mandatory hugepages. The bind sequence, the VPC's rules about source addresses,
and what an ENA does not offer are in [EC2.md](EC2.md).

## Open it

```go
d, err := dpdk.Open("0000:c1:00.1")   // PCI address, interface name, or vdev
if err != nil {
        log.Fatal(err)
}
defer d.Close()
```

A bare `Open` gives you **one transmit queue and no receive queues**. For both:

```go
d, err := dpdk.Open("0000:c1:00.1",
        dpdk.WithQueues(4),
        dpdk.WithSteering(packetio.SteeringFilter{
                Match: []packetio.Match{packetio.MatchVLAN(2043)},
        }),
)
```

If the device is still bound to a kernel driver, `Open` refuses with the exact
command that would hand it over - it never rebinds anything itself:

    dpdk: 0000:01:00.0 is bound to the ixgbe driver, which this backend cannot
    share. Hand the device over first:
        sudo dpdk-devbind.py --bind=vfio-pci 0000:01:00.0

## Copy packets in and out

A program that keeps packets in memory of its own does not need frames at all.
`ReceiveInto` copies a batch of packets into that memory, and `TransmitFrom` sends a
batch out of it:

```go
rx, tx := d.Rx(0), d.Tx(0)
const slot = 2048                       // room for any packet with an MTU of 1500
mem := make([]byte, 64*slot)
descs := make([]packetio.Desc, 64)
dropped := 0
for {
        for i := range descs {          // each time: Len is the packet's length afterwards
                descs[i] = packetio.Desc{Addr: uint64(i * slot), Len: slot}
        }
        n, tooLong, rxErr := rx.ReceiveInto(mem, descs)
        dropped += tooLong              // longer than a slot
        // descs[:n] say where the packets are, and how long, also with an error. Change them here.
        sent, txErr := tx.TransmitFrom(mem, descs[:n])
        dropped += n - sent             // no room now; this program does not try again
        if err := errors.Join(rxErr, txErr); err != nil {
                return err
        }
}
```

Fewer packets than entries does not mean that the queue is empty. There is no `Fill`,
`Recycle` or `Complete` to call.

## Send on another device without a copy

A packet normally stays in the memory of the device that received it, so sending it on another
device takes a copy. With an arena, several devices share their frame memory. That is for
a worker that receives on some devices and sends on others, such as a router or a bridge. A program that only receives,
or only sends, gains nothing:

```go
func forward(ctx context.Context) error {
	arena, err := dpdk.NewArena(8192, -1) // frames, and the memory node or -1
	if err != nil {
		return err
	}
	defer func() {
		arena.Recover(nil) // what is still held after an error
		if err := arena.Close(); err != nil {
			log.Print(err)
		}
	}()
	use := dpdk.WithArenas(dpdk.ArenaQueues{Arena: arena, Rx: 1, Tx: 1})
	lan, err := dpdk.Open("0000:01:00.0", use)
	if err != nil {
		return err
	}
	defer lan.Close()
	wan, err := dpdk.Open("0000:01:00.1", use)
	if err != nil {
		return err
	}
	defer wan.Close()

	// Open may return before the link is there: wan.Link() says when it is.
	in, out := lan.ArenaRx(0), wan.ArenaTx(0)
	packets, frames := arena.Packets(), make([]uint32, 64) // Receive needs room for 32
	for ctx.Err() == nil {
		n, _, err := in.Receive(frames)
		if err != nil {
			return err
		}
		for _, f := range frames[:n] {
			p := &packets[f]
			rewrite(arena.Frame(f)[p.Offset:][:p.Length])
		}
		rest := frames[:n]
		for len(rest) > 0 {
			sent, _, err := out.Send(rest) // 256 at most
			if err != nil {
				return err
			}
			if sent == 0 {
				break // the card has no room
			}
			rest = rest[sent:]
		}
		if err := arena.Release(rest); err != nil { // dropped
			return err
		}
	}
	return nil
}
```

Packets are numbers of frames. There is nothing to fill, recycle or reclaim: the frames of sent packets
come back when the queue is given more to send. A queue that sends nothing keeps the last ones, up to its depth.

- **How many frames?** Every queue needs as many as its depth and 64 more. Two devices with a receive and a send
  queue each, of the default depth, need 4352. What your program holds comes on top, and if it holds more, the
  queues have nothing to receive into.
- **One goroutine for each arena.** With two workers you make two arenas and open each device with both:
  `WithArenas(ArenaQueues{Arena: a, Rx: 1, Tx: 1}, ArenaQueues{Arena: b, Rx: 1, Tx: 1})`. The first worker then has
  `ArenaRx(0)` and `ArenaTx(0)` of each device, the second one `ArenaRx(1)` and `ArenaTx(1)`.
- **A number is a frame of its own arena only.** Every arena has the same numbers, and a number that is used with a
  queue of another one is not always noticed. `Arena()` of a queue says whose it is.
- **Stop the workers of its arenas** before you open or close a device, and open the devices of an arena one after
  another. Two calls at the same time end the arena. Some cards take a second or more for
  that, and the other devices of these arenas stand still meanwhile. Close the devices first, and then the
  arenas. If a card does not start or stop as it should, its arenas can end, also for the other devices that
  use them. After you have opened a device again, get its queues again, too.
- **A frame has one owner.** Forget its number once it is sent or released. An arena that notices a mistake stops
  working and says why, because a card might otherwise write into a packet that is in use. It cannot notice
  every one.
- **It does not work everywhere.** `NewArena` returns `ErrUnsupported` on arm64 and where DPDK works with
  physical addresses, as it does without an IOMMU, for example on most cloud instances, and `Open` returns
  it for drivers that cannot do it. Print the error, since it also says when only an option is wrong. To
  copy instead, close what is open and open all the devices with `WithQueues(1)` in place of `WithArenas`,
  and see "Copy packets in and out". Intel cards with the igb and ixgbe drivers can. Those with i40e and ice
  (X710, E810) can if you give `NewArena` the option `WithEALArgs("--force-max-simd-bitwidth=128")`. That
  holds for all devices of the process. Mellanox cards (`mlx5_pci`) can with DPDK 23.11.4, 24.11.2, 25.03 or a later one of
  these. Intel's igc and iavf, Broadcom and virtio cannot. Only the X550 and a ConnectX-6 Lx were tried with real
  traffic; the others are allowed because their source was read, in DPDK 23.11.

What the example does not show:

- `Arena.Alloc` gives frames for packets of the program's own. Fill in `Offset` and `Length` of their `Packet`. The
  `Tag`, `Options` and `User` fields say where a packet came from, what the card found out about it, and what the
  program likes to note. `ArenaRx.SetTag` sets the first of them.
- `Send` returns a `*BadPacket` if a packet has fewer than 17 bytes, is longer than the MTU of the device allows, or is
  not inside its frame, and then sends none of the 256 at most that it looked at.
  If the devices have different MTUs, look at the length first.
- `ArenaRx.Dropped` counts packets that the driver returned and `Receive` did not, and `ArenaTx.NumInFlight` the frames
  that a send queue still has.
- `WithArenas` does not go together with `WithSteering` (but for `Promiscuous`), `WithTSO`, `WithFrames`,
  `WithPowerOfTwoFrames`, `WithAffinity`, or `WithRingsPerQueue` of more than 1.
- A device that is made of others (`net_bonding`, `net_failsafe`) cannot be open together with one that has an arena.
- To try it without a card, open `net_null0` and `net_null1`, and give `NewArena` and `Open` the option
  `WithoutHugePages(256)`.

A program that wants its worker on one processor pins it itself. All functions are described in
[inplace.go](inplace.go); `go doc` does not show them, because they need the `dpdk` build tag.

`examples/dpdk/l3fwd -arena` is a complete program, for one device.

## Options

The ones every backend spells the same way:

    WithQueues(n) / WithTxQueues(n) / WithRxQueues(n)
    WithFrames(n) / WithFrameSize(n)
    WithSteering(f)
    WithAffinity(cpus...) / WithoutAffinity()

Specific to this backend:

    WithTxDepth(n) / WithRxDepth(n)   descriptor ring depths
    WithMTU(n)
    WithPromiscuous()
    WithChecksumOffload() / WithTSO()
    WithRingsPerQueue(n)              hardware send queues behind each TxQueue
    WithPowerOfTwoFrames()            frames as far apart as before v0.2.0; slower
    WithoutHugePages(megabytes)       virtual devices only
    WithDevArgs(s)                    driver arguments, e.g. "rx_vec_en=0"
    WithEALArgs(args...)              raw EAL arguments
    WithLogLevel(s)

## Gotchas

**`net_af_packet` needs `WithFrameSize(4096)`.** Its default ring frame is larger than
the room in a frame of 2048 bytes, and it then refuses to open.

**Do not rely on checksum offload for sending yet.** With `WithChecksumOffload()`
or `WithTSO()`, packets can go out with a wrong UDP or TCP checksum: drivers expect
part of it to be in the packet already, and this backend neither writes nor checks
that. Leave the options out, and send packets whose checksums are complete.

**A frame is not all packet.** DPDK describes every buffer with an `rte_mbuf`,
and here they live inside the frame region: each frame holds the mempool object
header, the mbuf, headroom, then the packet 320 bytes in. `Capabilities()
.MaxFrameSize` reports what is left, and a descriptor reaching back into the
mbuf is refused.

**Frames are not a power of two apart.** `WithFrameSize(4096)` puts them 4160
bytes apart, because at 4096 every mbuf lands on the same few cache sets and a
batch of them evicts itself. The extra cache line is never part of a frame's
room. There is nothing to set. `Region().FrameSize()` reports 4160:

    buf := region.Writable(d)                       // the room from d on
    i := d.Addr / uint64(region.FrameSize())        // which frame d is in
    start := i * uint64(region.FrameSize())         // and where it starts

Code copied from older examples that uses a shift to find the end of a frame can
panic on packets longer than 64 bytes. Use `Region.Writable(d)` instead.

Some devices keep the power of two: devices using physical I/O addresses (IOVA
PA), or for which DPDK does not say which they use, `net_af_xdp`, and, until
they have been tried, ConnectX-3 cards and arm64. The others fall back to it by
themselves, each port on its own, if the memory or their driver does not allow
it, or on Mellanox cards, if the queues are too close together in memory.
`Info().Stride` is the distance in use, and `Info().StrideReason` says why it
is the plain one. The extra line is 1.6% more memory at 4096: with hugepages
reserved to fit exactly, the last of several ports may not open.

**Frames come back late.** A driver reads transmit completions inside a burst
and nowhere else, and not until enough packets have gone since the last time:
32 on mlx5. A queue that stops sending mid-batch keeps those frames until it
sends more. `Complete` and `Reclaim` poke the driver when the queue is idle,
which is as much as DPDK allows.

**Untagged frames on a tagged link go nowhere.** Not a DPDK problem, but it has
cost us a day: transmit reports millions sent and the peer counts exactly zero.
Check what the link expects before blaming the card.

**Ownership failures are fatal, by design.** An address from outside the region,
a free that did not fit the returned ring, or a count that cannot be means the
backend can no longer prove where every frame is. `Err` returns `ErrQueueFailed`
from then on. Stop using the queue, close the device and open a new one. That does
not help if the driver attaches other memory to its buffers: `Err` says so then. `Reclaim`
still returns the frames that were kept for it before. The queue gives back no others, not
even those it had from a receive queue, so do not wait for `NumInFlight` to reach zero.

**A received packet has to be in the buffer the driver was given.** Driver modes that
attach other memory instead (`mprq_en=1` on mlx5, `rx_extmbuf_enable=1` on netvsc,
`ext-buffer=1` on vhost) and `net_ring`, which hands over the sender's buffers, are
refused by `Open`. So are the bonding modes 0, 2, 4 and 6, which do not say which packets
of a batch they took.

## Performance

64-byte frames, ConnectX-6 Dx at 100G, whole-machine CPU accounting.

All with default options, one goroutine per queue:

| | rate | cores |
| --- | ---: | ---: |
| transmit, one queue | 56.7 Mpps | 1 |
| transmit, two queues | 106.9 Mpps | 2 |
| transmit, line rate | **148.8 Mpps** | **3** |
| receive, one queue | **46.1 Mpps** | 1 |
| receive, line rate | **148.8 Mpps** | **8** |
| forwarding, one queue | 23.6 Mpps | 1 |
| forwarding, best efficient | **127.1 Mpps** | 8 |

The rings behind each queue are what make the transmit column scale: the
Mellanox PMD switches to copied descriptors at eight send queues, whose
per-queue ceiling multiplies, and a single send queue absorbs about a
quarter of what one core produces. `WithRingsPerQueue` overrides the choice
and `Info.RingsPerQueue` reports it.

On an Intel X550 at 10G, one core reaches **14.9 Mpps - line rate**.

For reference, C `testpmd` on the same hardware sends 47.5 Mpps on one core
where this backend sends about 56. Using DPDK from Go costs nothing that is Go.


## Examples

```bash
# what DPDK found, and who owns the device
sudo go run -tags dpdk ./examples/dpdk/info -i 0000:c1:00.1

# send at line rate -- queues are cores, and three are enough at 64 bytes
sudo go run -tags dpdk ./examples/dpdk/blast -i 0000:c1:00.1 \
    -src-mac 7c:c2:55:be:f4:e1 -dst-mac 7c:c2:55:be:f3:c7 \
    -vlan 2043 -dst-port 9000 -queues 4

# receive it on the other machine
sudo go run -tags dpdk ./examples/dpdk/drop -i 0000:c1:00.1 \
    -vlan 2043 -dst-port 9000 -queues 4
```

The smallest useful program is about 20 lines: `Open`, `TxQueue(0)`, and a
`SendFunc` loop. See the [main README's quick start](../README.md#quick-start).

Like the mlx5 backend, the queues-per-worker arrangement lives inside the
backend now: on a Mellanox PMD each `TxQueue` opened on a transmit-only
device with two or more queues is backed by four hardware send queues, dealt
to round-robin. One goroutine per queue is the whole recipe, and
`-queues-per-worker` survives only for measuring other arrangements.
