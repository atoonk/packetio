# afpacket - the one that always works

No hardware requirements, no build tag, no cgo, no setup. If the machine runs
Linux, this backend runs: a laptop, a VM, a container, a veth pair in CI.

It is also by far the slowest - roughly **1-2 Mpps**, against 66 for Direct
Verbs. It is here so that code written against this library runs anywhere, and
as the floor the other backends are measured against.

Receive is a TPACKET_V3 mmap ring, or a TPACKET_V2 one under
[`WithLowLatency`](#low-latency-receive); transmit is batched `sendmmsg`. A
transmit ring was tried and measured slower, so it is deliberately absent.

## What you need

`CAP_NET_RAW`. That is the whole list.

```go
d, err := afpacket.Open("eth0")
if err != nil {
        log.Fatal(err)
}
defer d.Close()
```

Unlike mlx5 and dpdk, a bare `Open` here gives you **one queue in each
direction**, so both examples in the [main README](../README.md#quick-start)
run as written.

## Options

    WithQueues(n) / WithTxQueues(n) / WithRxQueues(n)
    WithFrames(n) / WithFrameSize(n)
    WithSocketBuffer(bytes)
    WithPromiscuous()
    WithGSO()                 segmentation and checksum metadata per frame
    WithMultiBuffer()         a received packet may span several frames
    WithLowLatency()          wake the reader for every packet, not once a millisecond

There is no `WithSteering` and no affinity option, and both absences are
deliberate - see below.

## Timestamps

The kernel stamps every frame as it goes into the ring, and the backend hands
that time to anyone who asks:

```go
rx, _ := d.RxQueue(0).(packetio.TimestampReceiver)
descs, ts := rx.ReceiveTimestamps(256)
```

It costs nothing to offer, because the kernel writes the field whether or not
it is read. Note that with receive offloads on, the kernel coalesces segments
into one super-frame and stamps that once, when it coalesced: a measurement
over such a link sees a fraction of the packets it thinks it does. The clock is CLOCK_REALTIME as the frame went into the ring, not a
NIC reading off the wire, so it includes the trip up through the kernel and it
can step when the wall clock is adjusted. For a time taken on the wire use a
card that stamps, such as [mlx5](../mlx5/).

Offload metadata does not come back on this path: a device opened `WithGSO`
that needs both should use `ReceiveOffload`.
[`examples/timestamps`](../examples/timestamps) is a jitter meter built on this
and runs anywhere.

## Sending from your own memory

A packet does not have to live in this backend's region to be sent:

```go
if g, ok := d.TxQueue(0).(packetio.GatherTransmitter); ok {
        n, err := g.TransmitGather(segs, counts, nil)   // segs are yours
}
```

`sendmmsg` copies into the kernel before it returns, so there is nothing to
wait for and nothing to hand back: no frame is taken from the pool, no packet
pends, and `Complete` has nothing of this to give. `segs` holds every packet's
slices back to back and `counts[i]` is how many belong to packet i, so one
packet may be as many pieces as you have.

It is for a forwarder whose packets already sit in its own buffers. Copying
them into the region first protects against a device reading the memory after
the call, and here none does, so it is a copy of every byte for nothing. No
backend with a NIC doing its own DMA can offer this: `Capabilities().GatherTx`
says who can.

## Receiving a packet too big for a frame

`WithGSO` makes the kernel hand you TCP super-frames of up to 64 KB whole. The
straightforward way to hold one is a 64 KB frame, and that is what `WithGSO`
sets up on its own: 256 of them, 16 MiB. It works, and for a forwarder it is a
lot of memory to move a packet through.

`WithMultiBuffer` is the other answer. Keep small frames and let a big packet
lie across as many as it takes:

```go
d, _ := afpacket.Open("eth0", afpacket.WithGSO(),
        afpacket.WithFrameSize(2048), afpacket.WithMultiBuffer())

for _, desc := range d.RxQueue(0).Receive(64) {
        if desc.Options&packetio.OptContinued != 0 {
                // more of this packet follows in the next descriptor
        }
}
```

Every descriptor but the last of a packet carries `OptContinued`, the same
convention AF_XDP uses. Three things follow from a packet being several
descriptors:

- **The metadata is the packet's, not the frame's.** `ReceiveOffload` puts the
  `Offload` on the first descriptor; the rest are zero.
- **A partial checksum is yours to finish.** An ordinary frame gets its
  checksum completed here. A chained one cannot: no single frame holds all the
  bytes the sum covers, so `OffloadNeedsCsum` stays set and you finish it after
  you have put the packet back together. Nothing will tell you if you forget -
  the packet goes out with an unfinished sum.
- **Size your batch for the traffic.** A packet needs
  `ceil(len / MaxFrameSize)` slots. If it needs more than the whole `max` you
  passed, no call of that size could ever deliver it, so it is dropped and
  counted rather than retried forever. 64 KB over 2 KB frames means `max` of at
  least 33.

Transmit has always been able to do this: hand `Transmit` a chain marked the
same way and the kernel gathers it. `Capabilities().MultiBuffer` reports both
halves.

## Low-latency receive

By default the kernel hands packets over a block at a time, and a block that
is not full is handed over a millisecond after its first packet. Under load
that is free batching. For a ping, or one request waiting for its answer, it
is a millisecond of waiting at every receive queue on the path.

```go
d, _ := afpacket.Open("eth0", afpacket.WithLowLatency())
```

With the option the ring holds one slot per packet and `Poll` returns as each
packet is stored.

| | default | `WithLowLatency` |
| --- | ---: | ---: |
| one packet sent to reader running, veth pair | 0.9 ms | 0.01 ms |
| ping between two pods on two nodes, four queues each way | 5.06 ms | 0.13 ms |
| HTTP on one connection, same path | 203 req/s | 8,316 req/s |
| receive ring per queue, MTU 1500 | 10 MiB | 4 MiB |

Slots are sized for the interface MTU as it is at `Open`: 2048 bytes at 1500,
16384 at 9000. A packet larger than a slot (a super-frame under `WithGSO`, or
a full-size packet after the MTU was raised) stays on the socket's receive
queue and is fetched with one `recvfrom`. `Stats().Backend["socket_copies"]`
counts those.

What you give up is the batching. A forwarder that sends each packet on as it
arrives spends more per packet, and so does the next hop. On the same two
nodes, flooded with 1400-byte packets, the daemon used 40% more CPU per packet
at 130,000 packets a second and delivered two fifths fewer at the ceiling.
`Waiting(n)` on the queue reports whether a batch of `n` is ready, so a busy
caller can hold off a read and an idle one need not:

```go
rx := d.Rx(0)
if busy && !rx.Waiting(32) {
        // come back shortly; a batch is still forming
}
```

On those nodes a forwarder that held a queue for at most 100 microseconds,
once it had carried 100 packets in a millisecond and until 32 were waiting,
delivered what the default ring delivers at the ceiling (2.5 Gbit/s). A hold
of 50 microseconds and 16 packets delivered 8% less, and 200 microseconds was
no better than 100. A ping sharing the held queue took 0.28 ms, against 5.2 ms
on the default ring.

The mode depends on `PACKET_COPY_THRESH`, a socket option few programs set. It
has been run on Linux 6.8: on veth and virtio interfaces, and on an Intel X550
(ixgbe, 10 Gbit/s) under a router between two hosts. There a ping through the
router took 0.16 ms against 3.75 on the default ring, one connection carried
6,119 requests a second against 220, and bulk TCP ran at 9.3 Gbit/s on either
ring, a million super-frames of it through the socket queue.

On veth it has also been run in virtual machines on Linux 5.4, 5.14 (RHEL 9),
5.15, 6.1, 6.12 and 7.0: this package's tests, and the forwarding labs of a
router built on it, with no failure the default ring does not have. It has not
been run on a hardware NIC on a kernel other than 6.8.
`Stats().Backend["copy_mismatch"]` counts a packet whose two halves disagree,
which is what a kernel that behaves differently would produce. It stayed at
zero on all seven, and it should stay at zero.

## Why there is no steering

AF_PACKET is a **tap**, not a diversion. The kernel hands your socket a copy and
processes the original anyway. A filter here would only choose which copies you
receive; it could never keep traffic from the kernel, which is what steering
means on every other backend.

Rather than offer something weaker under the same name, this backend offers
nothing: its receive queues take everything and you select in your own loop.
`Capabilities()` reports no steering, so a program can ask rather than assume.

That tap behaviour is also the performance story. Point a line-rate flood at an
AF_PACKET receiver and the machine burns **~50 cores of softirq** to deliver
1.7 Mpps of useful packets - the rest is the kernel dutifully processing (and
dropping) the originals of everything you are reading copies of.

## Why there is no affinity option

This backend has no per-queue worker placement to configure - no `Pin`, no
placement machinery. Its ceiling is the kernel stack, not core placement, so
adding the option names would be uniformity theatre. mlx5, afxdp and dpdk all
place workers automatically and accept `WithAffinity`.

## Offload

`WithGSO()` turns on `PACKET_VNET_HDR`, so segmentation and checksum metadata
travels with each frame and a 64 KB super-frame crosses the device whole:

```go
d, _ := afpacket.Open("eth0", afpacket.WithGSO())
if r, ok := d.RxQueue(0).(packetio.OffloadReceiver); ok {
        descs, offs := r.ReceiveOffload(64)
}
```

A received frame whose checksum is only the pseudo-header partial is completed
on the way out, and a VLAN tag the kernel stripped is put back with the checksum
offsets shifted to match.

`Offload.HdrLen` on a received super-frame is a hint. The kernel reports how
much of the packet it holds in one piece, which is the header length on veth
and virtio and the whole first segment on ixgbe (1518 where the headers are
70 bytes). Parse the headers, or count from `CsumStart`.

## Performance

64-byte frames on a ConnectX-6 Dx, one core:

| | rate | cores |
| --- | ---: | ---: |
| transmit, one queue | 1.7 Mpps | 1 |
| transmit, sixteen queues | 17.4 Mpps | 16 |
| receive, under a line-rate flood | 1.4 Mpps | **50** |
| receive, offered 12 Mpps | **12.0 Mpps** | 16 sockets |
| forwarding, under a line-rate flood | 0.01 Mpps | **50** |
| forwarding, offered 12 Mpps | **7.1 Mpps** | 16 sockets |

Those core counts are not a typo and they are the whole story: under a
148.8 Mpps flood the kernel processes every frame whether or not your program
reads a copy, so the machine burns 50 cores to hand you 1.4 Mpps.

Note the two pairs of rows. **AF_PACKET does not slow down under overload, it
collapses.** Offered 12 Mpps it takes all of it; offered 25 it takes 3;
offered a full 148.8 it takes 1.4 and forwards essentially nothing. That is
receive livelock, and it is the one failure mode here that gets worse the
harder you push. Every other backend in this repository holds its number under
a full flood. If you are using a packet socket, keep the offered load well
under its knee.

Transmit does scale with sockets, at about 1.1 Mpps each: 1.7 / 2.5 / 4.6 /
9.0 / 17.4 on 1 / 2 / 4 / 8 / 16. Receive barely moves, because there the
ceiling is the kernel's own processing of every frame on the wire and not how
many rings you drain it into.

## What it is good for

- **Development and CI.** The conformance suite runs against this backend on a
  veth pair, so the contract in [BACKENDS.md](../BACKENDS.md) is verified on
  every machine with no hardware at all.
- **Tools and probes** where a million packets a second is plenty.
- **Portability insurance.** Write against the API, ship everywhere, and switch
  the import on the machines that have the hardware.

## Examples

[`hello`](../examples/hello) uses this backend, is about a hundred lines, does both
directions, and runs on any interface:

```bash
sudo go run ./examples/hello -i eth0
```
