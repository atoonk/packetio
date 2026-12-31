# Changelog

## Unreleased

**dpdk: send a packet on another device without copying it.** `NewArena` makes frame memory that several
devices share, and `WithArenas` opens a device with it. What one device received another one can send
as it is. See [Send on another device without a copy](dpdk/README.md#send-on-another-device-without-a-copy).
Programs that do not use it work as before.

## v0.3.2

**dpdk: Mellanox cards from the ConnectX-4 on have their frames 64 bytes further apart
too.** Other cards have had this since v0.2.0; for these it had not been tried. The headers
of the frames then share the processor's cache better. On a ConnectX-6 Lx one core forwarded
20% more small packets.

- **`Region().FrameSize()` is no longer a power of two on these cards**, but 4160 with
  4096-byte frames. Code that finds a frame or its end with a shift or a mask has to change:
  use `Region.Writable(d)` and `d.Addr / uint64(region.FrameSize())`, as v0.2.0 says below.
  `WithPowerOfTwoFrames` keeps the old distance.
- They need as much more memory as the others: 1.6% with 4096-byte frames, 3.1% with 2048.
- ConnectX-3 cards and arm64 keep the old distance, because it has not been tried there. So
  does a card with `mr_mempool_reg_en=0` or `mr_ext_memseg_en=0`.
- So does a port whose queues are too close together in memory. That can happen with a
  `WithFrames` that does not give every queue a multiple of 64 frames, or if the queues have
  less than 2 MB of frames each. `Info().StrideReason` says so.

**dpdk: without `WithFrames` a queue may get up to 63 frames more than before, on all
cards.** They make every queue's frames begin on a page, which Mellanox cards need with the
new distance.

**dpdk: `ReceiveInto` and `TransmitFrom` check buffers and entries with less work.** What
they accept and what they refuse has not changed.

## v0.3.1

**dpdk: Mellanox cards may receive with the vector functions of their driver.** The driver
uses them where they fit, for example not with packets in several frames. Until now `Open`
switched them off with `rx_vec_en=0`, because receiving once stopped after a few hundred
packets with them. That was a fault of this package before its first release, not of the
driver: `Receive` asked for no more packets than the last `Fill` had posted, and the vector
functions return nothing to a program that asks for fewer than four. It was fixed at the time
and the argument was left in. On a ConnectX-6 Lx one core forwarded 10% more small packets.
A program that spends most of its time on other work may see no gain.

- `WithDevArgs("rx_vec_en=0")` switches them off. `Open` does so by itself for a receive
  depth below 32, which they are not made for, if the card is named by its interface or PCI
  address and not as part of a bonding device. An argument in the name you pass to `Open`
  counts as well. Neither changes a device that DPDK has started already in this process,
  for an earlier `Open` or because it was named in `WithEALArgs`.
- A program that keeps so many frames that a receive ring runs empty has to give back up to
  as many as the ring holds before packets come again. Until now one was enough.
- `PortStats().NoBuffer` counts all the buffers of a refill that failed, not one. It can
  also rise when no packet was lost: `Missed` says how many were.
- Received packets can now have `OptL3ChecksumOK` and `OptChecksumOK` without checksum
  offload. The card has checked them all the same. `Capabilities().RxChecksumFlags` stays
  false then, so do not count on them.
- ConnectX-3 cards have another driver, mlx4, which refuses arguments it does not know. It
  got this one too, and by its source `Open` failed for that. It no longer gets it. This was
  not tested on such a card.

## v0.3.0

**Two optional calls for programs that copy packets anyway.** `ReceiveInto` of
`BatchReceiver` copies a batch of received packets into the caller's memory, and
`TransmitFrom` of `BatchTransmitter` sends a batch out of it. The caller owns no
frames and has nothing to recycle or free. In this release dpdk queues have them.

**dpdk: `ReceiveInto` copies in C.** For 8 entries or more, one call into C takes the
packets from the driver, copies them and hands the buffers back. Packets that `Poll` or
`NumReceived` have found are copied first, in Go. Such a queue does not deliver a
packet that is outside its own frames; it fails, and `Err` says why.

**dpdk: `TransmitFrom` copies and sends in one call into C.** Only when no frame has
come back yet is the driver asked for some first, in another. It usually costs less than
`SendFunc`, because nothing is called for each packet. On a device opened with transmit
checksum offload it is `SendFunc` underneath, and costs the same. As long as a queue is
used for nothing but `TransmitFrom` and `SendFunc`, C also takes the frames the driver has
freed directly.

**dpdk: `SendFunc` offers the driver the whole batch.** It used to cut a batch to
the room it knew of. Many drivers free finished packets only when they are given
new ones, so there was more room than that, and the rest of the batch needed a
second call. After the driver has refused some, `SendFunc` goes back to the room it
knows of for a while, or it would build most of a batch for nothing each time.
`TransmitFrom` does the same. `Alloc`, `Transmit` and `NumFreeSlots` have not
changed on a queue that works. `NumInFlight`, and `in_flight` in the statistics, can now
be up to twice the depth: some of those frames are finished, and have not been taken back
yet.

**dpdk: a driver may use a queue's buffer rings from another thread on arm64 too.**
virtio-user does so when it reconnects. The Go side of the rings relied on the order
in which x86 makes stores visible. This was not run on arm64: a test runs the C side of
the rings with ThreadSanitizer and the Go side with the race detector, on amd64.

**dpdk: an address from the driver that is not exactly one of the buffers it was given
ends the queue.** `Err` says which address it was. One inside a buffer used to be
rounded down to its start, so that a frame could have two owners.

**dpdk: a packet that is not in the buffer the driver was given ends the queue.** Some
drivers can attach other memory to a buffer, and the bytes behind the header are then
not the packet. The queue looks at the flags for that, and at the buffer's address.
`Open` refuses the driver arguments that switch this on: `mprq_en` (mlx5),
`rx_extmbuf_enable` (netvsc) and `ext-buffer` (vhost). It also refuses `net_ring`, which
always hands over the sender's buffers. Use `net_memif`, or `net_vhost` with
`net_virtio_user`, to connect two programs.

**dpdk: a queue fails when it sees its driver break the rules**, instead of using a frame
that the driver may still have. It looks for these:

- packets taken out of the middle of a batch. The driver has then moved the ones it refused,
  and that is what the queue sees
- the first packet that the driver refused, but has freed
- more buffers freed or received than the driver can have. When sending this is compared
  before each batch, after the callback of `SendFunc` has run, and when receiving once at
  the end of a call, also if there was no packet
- a count above what was asked for or offered, sending or receiving
- an address that is not one of the queue's own buffers
- a packet in a chain of buffers that does not add up

**The normal build goes by the number of buffers, and that can be fooled.** Say packets A
and B are with the driver, and it frees A twice and keeps B. Two went out and two came
back, so the queue sees nothing wrong, and may write two new packets into the one frame. For
sending, a build with `-tags packetio_checked` knows which buffers the driver has. It finds
this, and a freed packet behind the first refused one. It looks before each call to the
driver, also when one batch goes out in several. Use it to test a driver that you do
not trust yet. If a frame has been sent again before the driver frees it a second time,
nobody can tell. Once `Transmit` has sent something, a freed frame may also be one of
another queue of the device, because `Transmit` can send those. `SendFunc` and
`TransmitFrom` can use a freed buffer again at once, and no build then looks whether the
driver has changed the pool or the next buffer that its mbuf names.

When receiving, only the checked build ends the queue for a packet that says it is in one
buffer and still names a next one. DPDK does not allow that. The normal build delivers the
packet, and does not look at `next`: it is in the second cache line of the mbuf, and to read
it cost 2 to 5 cycles a packet on an X550. With a driver that does this the queue loses a
buffer each time, until it stops receiving. No frame gets two owners. You would see
`supply_empty` rise in the queue's statistics while `outstanding` stays high, although the
program has given all its frames back. Neither build compares the two lengths that a driver
writes for a packet in one buffer, `pkt_len` and `data_len`: the packet is `data_len` bytes.

`SendFunc` and `TransmitFrom` then return the error and how many packets are known to be
sent. If the driver took packets out of the middle of a batch, freed too many or gave a
wrong count, nothing is known of the last call to it, and none of those packets are
counted, unless it said that it took them all. If the driver had the batch by then,
`Transmit` and `TransmitOffload` return all they were offered, because none of the frames
may be used again. If not, they return zero and the frames are still the caller's. The
statistics count only the packets known to be sent, and the failure in `Errors`. If several
hardware rings behind one queue fail, `Err` stays with the error of the first.
`SendFunc` returns the failure of the ring it sends with. If its callback has sent by another
ring of the queue and that one fails, only `Err` says so.
`NumCompleted` can also be the call that finds the fault and ends the queue. Like the rest
of a queue it is for the goroutine that uses the queue, and not for one that watches it.

These checks have a price for programs that use neither of the new calls as well. With
DPDK's null driver and 64 packets a batch, `SendFunc` needs 222 instructions a packet
instead of 218, `Alloc`, `Transmit` and `Complete` together 278 instead of 274, and
receiving 185 instead of 177. With 8 packets a batch it is about 8% more. A `Receive` that
finds nothing needs 777 instead of 726.

**dpdk: a failed queue gives nothing back.** What the driver says is free may still be in
use. `Complete` and `Reclaim` return only what was kept for `Reclaim` before, `Alloc` and
`Fill` do nothing, and `NumFreeSlots` and `NumFreeFillSlots` are zero. So frames of receive
queues can be stuck in a failed transmit queue, and `NumInFlight` stays above zero. Close
the device and open it again. That does not help if the driver attaches other memory to its
buffers; `Err` says so then.

**dpdk: bonding modes 0, 2, 4 and 6 are refused by `Open`.** DPDK's driver moves refused
packets to the end of the batch there, so a frame could be used again while it was being
sent. Modes 1, 3 and 5 work. netvsc inside `net_failsafe` is opened with `tx_copybreak=0`,
because it could free a packet and then refuse it.

`Open` returns `ErrUnsupported` for these modes, and for the driver and the driver arguments
above that use other memory.

**dpdk: finished frames are asked for with care on ixgbe, i40e, ice, txgbe and ngbe.**
Their cleanup call may look at a descriptor that is not in use: ixgbe, i40e and ice count
one too many, and txgbe and ngbe do not count in one of their two versions. On ixgbe
without its vector functions (the SIMD code that DPDK takes by default on x86) and without
offloads the program crashed. With transmit checksum offload a frame could come back before
the card had sent it. The default was not affected. Without the vector functions an idle
queue of such a card can now keep up to 62 finished frames until it sends again.

**dpdk: an IPv4 fragment gets no UDP or TCP checksum.** With `WithChecksumOffload` or
`WithTSO` the card was asked for one, and in a later fragment could write it into the data.
Now it computes only the checksum of the IP header, and `TransmitOffload` refuses an
`Offload` for a fragment with `ErrBadLength`. The other known problem of these options is still there: see
`WithChecksumOffload`.

**dpdk: `net_memif` is offered at most 128 packets in a call.** With 256 or more it never
returned in some versions of DPDK, among them 23.11.0. Larger batches go in several calls.
The same goes for `net_failsafe` and `net_bonding`, which can have a memif below them.
`Batches` in the transmit statistics counts each driver call that took at least one packet.

**dpdk: a driver is asked for a multiple of eight packets.** DPDK requires that of a program
that is to work with every driver. `Receive` passed on the number it was given, and a driver
may return nothing for one like 9 or 31, for as long as the program asks for it. We found no
such driver in DPDK 23.11: the vector functions of ixgbe, i40e, ice, iavf, mlx5 and virtio
round the number down themselves. With the other drivers `Receive(31)` now asks for 24
packets, and the rest comes with the next call. Packets that `Poll` or `NumReceived` already
took are still handed over up to the number you ask for.

**dpdk: frames that your program never saw go back to the driver.**
net_memif takes 32 buffers at a time (one by one if `bsize` is larger than the room in a
frame), and net_vhost with a packed ring as many as it is asked for, up to 32. They free
those that no packet needs, and with too few they receive nothing. `Fill` made these free,
but gave the driver only as many frames as it was asked for, and a receive call that found
nothing did nothing with them. The buffers of packets that the queue drops, such as those
that span several, stayed free as well. So the driver could run out while most of the frames
were free, however many the queue had, and `Poll(-1)` waited for ever. Now every frame that
your program never saw goes back to the driver without your counting it: at once if the
packet was dropped, and otherwise with the next `Fill`, on top of the number you pass, or
with a receive call that finds nothing. Frames that you hold back stay out.

This can change what `Fill` returns to an existing program. The result is still never more
than the number you pass, and what the driver gets beyond that number is not reported. But
the frames that came back unused no longer stay behind for later calls. So a program that
asks for more than it has recycled gets a smaller number sooner, and 0 when it has no free
frame of its own and none has come back. Before, such a call could draw on frames that the
program never knew it had. `Filled` in the receive statistics counts every frame that the
driver gets, also those it gets again.

Two faults of net_memif in DPDK 23.11 are left. If its packet buffers (`bsize`) are larger
than the room in a frame, and it finds no buffer for the rest of a packet that spans
several, it loses the ones that it had filled. A queue with few frames, fewer than about
three times as many as it asks for packets in a call, can stop that way. net_vhost drops the
packet then, and counts it nowhere.

The other is in sending. If `bsize` is smaller than the room in a frame, a packet larger
than `bsize` takes several slots of the ring, and when too few are free net_memif can write
over packets that the receiver has not read yet. They are lost, and nothing counts them. To
avoid it, make `bsize` at least as large as the packets you send.

**Error texts and counters.** `ErrBadLength` now reads `packetio: invalid length`,
because it is also returned for a descriptor. The error of a failed dpdk queue names the
queue and says what to do. The dpdk receive statistics have a new counter `too_long`:
packets that `ReceiveInto` dropped because the entry was too short.

This release was run on an Intel X550 (ixgbe), with the driver's vector functions and
without them, on a Mellanox ConnectX-6 Lx (mlx5) and an AWS ENA (ena), and on net_memif,
net_virtio_user, net_vhost, net_af_packet and net_null. For i40e, ice, iavf, igb, igc,
vmxnet3, bnxt, netvsc, net_tap, net_af_xdp, net_failsafe and net_bonding the driver's source
in DPDK 23.11 was read instead.

Known, and not new: net_af_xdp, netvsc, and bnxt while it resets a ring may use a queue's
buffers from two threads at the same time, which can give a frame two owners. With net_af_xdp and netvsc,
receive and send from one goroutine.

## v0.2.1

**dpdk: `SendFunc` writes and sends its frames in one pass, and `Fill` no longer
touches the mbufs.** `SendFunc` made a descriptor for each of its own frames, which
`Transmit` then checked and read back. Now the lengths go straight to C, which
writes the mbufs, sends them and counts them. `Fill` only hands over addresses, and
an mbuf is made ready when the driver takes it. On an X550 forwarding 64-byte
packets this saved about 36 cycles a packet. A program that receives, copies and
sends needs about 150 instructions a packet less than with v0.2.0, counted with
DPDK's null driver.

`Complete` also returns finished frames to the pool with one copy less, which helps
programs that send with `Alloc` and `Transmit` too. A device with transmit
checksum offload enabled sends as before.

**dpdk, afpacket, mlx5: the callback of `SendFunc` may send with the same queue.**
Both calls kept their descriptors in one array. The inner call wrote over those of
the outer one, so one frame went out twice and another was lost.

**dpdk, afpacket, mlx5: a very large count no longer stops `SendFunc`.** The count
was added to the number of packets on their way, and `math.MaxInt` made that
negative. Finished frames were then never taken back, and after the first ring full
nothing was sent. On afpacket, `Receive` with such a number panicked.

## v0.2.0

**dpdk: a batch is received, and an ordinary one sent, in one call into C.**
`Receive` and `Transmit` crossed into C for the burst and did the rest in Go: a
check and an mbuf for each descriptor sent, a read of the mbuf and a descriptor
for each packet received. Those loops now run on the C side of the same
crossing. What they do is unchanged: the same checks, a stop at the first bad
descriptor with the ones before it sent, the same counters and errors, and what
the driver does not take stays the caller's. A received packet that must be
refused is left to the Go code. So are batches with an `Offload`, and every
batch sent on a device opened with checksum offload. Measured on one core of an
AMD EPYC 4244P against a driver that does nothing, per packet in batches of 32:
sending 9.6 to 5.2 ns, receiving 6.7 to 3.7. Single packets gain nothing worth
the name. On an X550 forwarding 64-byte packets it saved about 40 cycles a
packet on top of the new distance between frames. No allocations, and nothing to
set. Tests: random batches and random mbufs, good and bad, go through both and
are compared, for sending down to the memory left behind, and the randomised
ownership test runs over both.

**dpdk: frames are one cache line further apart.** A frame of 4096 bytes used to
start 4096 bytes after the one before it, so every mbuf fell on the same few
sets of the processor's cache, every packet header on a few others, and a batch
of packets pushed itself out. Frames are now 4160 bytes apart, or in general
`WithFrameSize` plus 64. On an X550 forwarding 64-byte packets it saved about 40
cycles a packet. There is nothing to set.

**`Region.FrameSize()` therefore no longer returns a power of two on this
backend**, and it is no longer the number given to `WithFrameSize`, which is what
`Info().FrameSize` still says. All arithmetic on descriptor addresses has to use
the distance:

- To find the end of a frame with a shift or a mask is wrong. The slice can come
  out too short and panic, on packets longer than 64 bytes. Code that makes a
  packet longer in place, for a VLAN tag say, can drop packets of 61 to 64 bytes
  instead, and say nothing. For some frames the room comes out too large, and
  code that fills it writes into the next frame.
- To find the number of a frame with a shift or a mask can silently calculate
  the wrong frame number.
- To divide by `Info().FrameSize`, by the number given to `WithFrameSize` or by a
  constant can do so too.
- To take `Region.FrameSize()` as the largest packet is wrong: the device refuses
  such packets. Use `Capabilities().MaxFrameSize`.

Use `Region.Writable(d)` for the room a packet has; it finds the frame without a
division. Use `d.Addr / uint64(region.FrameSize())` for the number of a frame.
The entry on `FrameSize` under v0.1.17 shows how to change the code. A test that
passes does not show that your code is right: one with 64-byte packets can miss
the problem, and so does one on a device that keeps the old distance, see below. Look at every
use of a frame size instead. Several ports in one process may have different
distances, so ask each port's own region. If you cannot change your code yet, set
the new option `WithPowerOfTwoFrames()`, which keeps the old distance, or stay on
v0.1.18. The other improvements still apply then.

`WithFrameSize` still takes a power of two, and `MaxFrameSize`, `Writable` and
`SendFunc` give a packet the same room as before. `Info` has two new fields,
`Stride` and `StrideReason`, so a literal of that struct without field names no
longer compiles.

The cost is memory: 1.6% more with 4096-byte frames, 3.1% with 2048, 12.5% with
512. Hugepages reserved to fit exactly may now be too few. Each port decides for
itself, so of several ports the first take the new distance and the last may
find too little left and fail to open: reserve that much more.

Devices using physical I/O addresses (IOVA PA), or for which DPDK does not say
which they use, and `net_af_xdp` keep the old distance, and so do Mellanox cards
and arm64 until it has been tried there. `Open` also falls back to it where the
new one fails: when the memory or a queue's mempool cannot be had, when the
check of the finished mempools finds a buffer out of place, or when the driver
refuses to set up a queue. A port that cannot be configured or started is an
error, as before. `Info().Stride` reports the distance and `Info().StrideReason`
why it is the old one; `examples/dpdk/info` prints both. `Open` now checks every
mbuf of every queue, and does so before it sets up the first queue, where it
used to check a sample.

**dpdk: `Poll` and `NumReceived` leave alone what `Receive` returned.** They take
packets from the driver to see whether there are any, and did so in the slice an
earlier `Receive` had returned. A program that called one of them before
`Recycle` then gave back the new packets twice, and lost the frames of the first
batch. It has been so in earlier releases too. Now the slice stays as it is until
the next `Receive`.

**dpdk: a busy ixgbe transmit queue can take more batches of 32 whole.** The
driver frees transmitted buffers only inside a burst, 32 at a time, and only
once fewer than `tx_free_thresh` descriptors are left. At its default of 32 that
left room for little more than one batch, so a batch was often cut in two, each
piece a burst of its own. The threshold is now 64 on queues of 128 descriptors
or more. On an X550 forwarding 64-byte packets on one core of an AMD EPYC 4244P
at 3.6 GHz that saved 18 cycles a packet, give or take 7; 128 and 256 did no
better. A forwarder that is offered more than it can send also drops less: in one
such test on the X550, about 86,000 packets for 5 million forwarded, not 680,000. With
the other changes of this release it was between 6,600 and 14,400.

## v0.1.18

**dpdk, afpacket, mlx5: a transmit queue gives back every frame it was lent.** A
program that forwards sends a receive queue's frames on a transmit queue and gets
them back with `Reclaim`. If it also called `Complete` or `SendFunc` on that
transmit queue, those frames were lost: they were offered to the wrong free list,
which refused them, and in time the receive queue had none left. The other way
round, `Reclaim` handed out frames that `SendFunc` had sent, and a program that
recycled them to its receive queue lost those too. Now both ways of sending work
on one queue:

- `Complete` and `SendFunc` keep the frames of other queues until you call
  `Reclaim`.
- `Reclaim` returns the frames you sent, and never those of `SendFunc`. They
  count towards `max`, so it can return fewer than `max`, or none, while there are
  more. `NumInFlight` says whether there are.
- `Reclaim` returns kept frames oldest first within each ring, and takes the
  rings in turn, so a busy receive queue does not keep the frames of another
  waiting. Across rings there is no order. If you forward from several receive
  queues, find the queue a frame belongs to by its address, not by the order in
  which you sent.
- Kept frames take up room in the ring, and count in `NumInFlight` but not in
  `NumCompleted`. **A program that forwards and never calls `Reclaim` now stops
  sending**, where it used to lose its frames. `Stats().Backend["held"]` is the
  number of kept frames.
- After `Close` on one transmit queue, `Reclaim` and `Complete` still return what
  it has, until the device is closed.

A transmit queue used in only one of these ways, forwarding with `Reclaim` or
sending the program's own packets, did not lose frames this way. AF_XDP does not
support forwarding like this, and has not changed.

**dpdk, afpacket, mlx5: `SendFunc` leaves what `Alloc` returned alone.** Both used
one array for their descriptors. After an `Alloc` and a `SendFunc`, the slice from
`Alloc` named the frames `SendFunc` had just sent. A program that then sent or
freed that slice gave away frames the NIC was still reading, and lost its own.

**dpdk: a frame sent through another ring comes back to its own.** With several
rings behind one `TxQueue`, a batch goes to the next ring whatever ring its
frames are from. So frames went out by a ring they did not belong to when a
caller sent the rest of a batch again after a short `Transmit`, sent one
allocation in two parts, or called `Alloc` twice before `Transmit`. `Complete`
then offered them to the wrong free list, which refused them: they were lost,
and in time the queue had none left. The counters showed it only as refused
frames. It needs more than one ring: `WithRingsPerQueue`, or a Mellanox card
opened with two or more transmit queues and no receive queue, which gets four.
`SendFunc` was never affected. `Free` already found the right ring, and now
`Complete` does as well.

**mlx5: frames sent before a refused descriptor come back.** `Transmit` stops at a
descriptor that does not name bytes in one frame, and sends what is before it.
The NIC was not asked to report that part, so its frames stayed with the NIC
until the queue sent something else. A program that waited for them first waited
for ever. It has been so since the first release, for cards and options with which
a queue entry holds one packet.

**dpdk: a checksum the driver calls "none" is no longer reported as good.** DPDK
gives a received checksum one of four states in two bits, and only one bit was
looked at, so "the data was verified, but the checksum in the packet is not
right" counted as good. Of the drivers in DPDK 23.11 only `net_tap` could reach
this, for UDP over IPv4 without a checksum: such a packet had `OptChecksumOK`,
and now has only `OptL3ChecksumOK`. virtio, vhost and hinic also use that state,
but never together with a good IP header, without which neither option is set.

**dpdk: queues of different depths get the frames they need.** `Open` gave every
queue the same number of frames, whatever its depth. A receive queue of 4096
next to seven transmit queues of 256 got 2048, half of what its ring holds: some
drivers then refuse to start, and others start with a ring they can never fill.
A transmit queue had the opposite problem. The ring its finished frames come
back through was sized for its own frames, not for its depth, so a forwarder that
sent more of a receive queue's frames than that lost the rest, and the queue
failed with `ErrQueueFailed`.

Now a transmit ring gets at least twice its depth. A receive queue does too, or
gets as many frames as it takes to fill its own ring and every transmit ring it
feeds, with 64 to spare, if that is more. Some drivers give nothing back from
a full ring until they are sent another packet, so with fewer a program that
forwards without copying can stop for good. This takes the transmit queues to be
divided evenly over the receive queues. It holds up to 2097152 frames, the most a
device can have: if `Info().Frames` says so many, sending received frames on
without a copy can still stop.

**Without `WithFrames`, and below that limit, no queue gets fewer frames than
before, and some devices take more memory.** With the default depths, one hardware
ring per transmit queue, and as many receive as transmit queues it is 1.6% more at
most: 4160 frames for one of each, where it was 4096. With receive queues much
shallower than the transmit rings it can be several times as much, for example
751040 frames and not 65536 with 43 receive queues of 256 beside one transmit
queue with four rings of 4096. If `Open` finds too little memory then,
`WithFrames` with the old number brings back the old size.

With `WithFrames` you set the total. **`Open` now refuses some counts it used to
take**, and says how many are needed, where `spare(depth)` is 64 or the depth, if
that is less:

    transmit queues x rings per queue x (transmit depth + spare(transmit depth))
      + receive queues x (receive depth + spare(receive depth))

That is enough to open the device, to send, to receive, and to forward by copying.
It is not enough to send received frames on without a copy, or for a program
that keeps frames for a while: see `WithFrames` for that.

**dpdk: a full transmit queue asks its driver again.** virtio gives finished frames
back only when it is sent another packet and needs the room. With a ring as large
as the depth asked for, or larger, nothing more was offered to it once the ring had
filled up, and the queue never sent again. Now a full queue offers one packet, and
`NumFreeSlots` says 1 then. The driver may refuse it. The ring virtio is given is
also 64 smaller than the depth on queues of 128 or more, so that it goes on in whole
batches and not one packet at a time. On bnxt, whose driver has no call for it, an idle
queue's last frames are now asked for with an empty burst; that is untested on a
card.

**dpdk: a ring without free frames does not stop the others.** With several rings
behind one `TxQueue`, `Alloc` only looked at the ring whose turn it was. A program
that allocated twice before it sent could use up one ring's frames, and `Alloc`
then returned nothing for good, although the next ring had plenty.

**dpdk: `Receive` of fewer than eight packets works with every driver.** Many
drivers receive in groups of 4 or 8 and gave nothing at all to a caller that asked
for less than a group. The queue now asks for eight and keeps the rest for the next
call.

**dpdk, mlx5: finished frames go back to the pool as a batch.** A program
that receives, copies and sends with the dpdk backend needs about 50 instructions a
packet less than with v0.1.17, counted with a driver that does nothing.

**dpdk: each queue knows whether its driver is iavf.** Asking that driver for an
idle queue's last frames corrupts its ring, so it is not asked. The answer was
kept by port number, also after the device was closed, so a port number used
again for a different driver could get the wrong one.

**Known problem: checksum offload for sending, in the dpdk backend.** With
`WithChecksumOffload` or `WithTSO`, packets can go out with a wrong UDP or TCP
checksum. Drivers expect part of it to be in the packet already, which this
backend neither writes nor checks, and fragments get a checksum they must not
have. It has always been so. Until it is fixed, leave these options out and send
packets whose checksums are complete.

## v0.1.17

**dpdk: `Poll` reports a receive queue that has failed.** It reported no packets,
as on a quiet link, and with a negative timeout it waited for ever. It now
returns the error `Err` has, once the packets received before the failure are
handed over.

**dpdk: a queue depth of 65536 or more is refused.** DPDK counts descriptors in
sixteen bits, so 65536 reached the driver as zero: the device opened, and then
sent nothing and reported nothing. `Open` now refuses such a depth and says that
32768 is the most.

**Do not assume that `Region.FrameSize()` is a power of two.** It never was a
promise, but the examples `l3fwd`, `dpdk/l3fwd` and `sweep` turned it into a
shift to find the end of a frame. They now call `Region.Writable`, and the
documentation of `Region` says what each method is for: `FrameSize` is the
distance between frames, `Writable` the room a packet has, and
`Capabilities.MaxFrameSize` the largest packet. If your code computes
`TrailingZeros(FrameSize())` or masks an address with `FrameSize()-1`, perhaps
because it started as one of those examples, change it: from v0.2.0 the
DPDK backend uses distances that are not powers of two.

    // before
    shift := bits.TrailingZeros(uint(region.FrameSize()))
    end := (d.Addr>>shift + 1) << shift
    buf := region.Bytes()[d.Addr:end:end]

    // after
    buf := region.Writable(d)

Where you need the number of the frame, for a table with one entry a frame, it is
`d.Addr / uint64(region.FrameSize())`. The frame starts at that number times
`FrameSize()`.

**dpdk: a received packet has to lie in its own buffer.** The offset and length
a driver reports were checked against the frame the resulting address is in. An
offset far enough off could name a place in another frame, pass, and hand out a
frame that belongs to somebody else, while the one delivered was lost. It is now
measured in the buffer that was delivered, and counted as `bad_len` otherwise.
No driver is known to do this.

**dpdk: a refused chained packet gives back all of its buffers.** This backend
refuses a packet that spans several mbufs, which its configuration keeps from
arriving. Only the first buffer went back to the pool, so a driver that sent
such packets anyway would have drained the receive queue a buffer or two at a
time, with nothing but the `chained` counter to show for it. Found by the
randomised ownership test once its driver sent real chains; not seen on a NIC. A
chain that does not add up, such as one that loops or names another queue's
buffer, gives nothing back and fails the queue with `ErrQueueFailed`.

## v0.1.11 to v0.1.14

**afpacket: `WithLowLatency`, a receive ring that wakes its reader for every
packet.** The default TPACKET_V3 ring hands packets over a block at a time,
and a block that is not full is handed over when its 1 ms retire timer fires.
A lone packet therefore waits up to a millisecond at every receive queue on
its path. The option selects a TPACKET_V2 ring instead: one slot per packet,
no timer. Slots are sized for the interface MTU at `Open` (2048 bytes at 1500,
16384 at 9000), and `PACKET_COPY_THRESH` keeps anything larger, such as a
segmentation super-frame, whole on the socket's receive queue, from where it
is fetched with one `recvfrom` in its place in the order. The default is
unchanged. Measured on a veth pair, one packet sent to a parked reader running:
0.9 ms to 0.01 ms. Measured between two Kubernetes pods on two nodes (KVM
guests, Linux 6.8, four such queues on the path each way): ping 5.06 to
0.13 ms, HTTP on one connection 203 to 8,316 requests a second, bulk TCP 9.4
to 21.6 Gbit/s. The ring is 4 MiB a queue where the default is 10. The cost is
the batching the block gave for free: a forwarder that sends each packet on as
it arrives used 40% more CPU per packet at 130,000 packets a second, and a
flood of 1400-byte UDP delivered 1.4 to 1.8 Gbit/s where the default delivers
2.5 to 2.8. `RxQueue.Waiting(n)` reports whether a batch of `n` is ready, so
a caller can batch for itself when it is busy: a forwarder that held a busy
queue for at most 100 microseconds, or until 32 packets waited, delivered the
default ring's 2.5 Gbit/s again. New counters in
`Stats().Backend` for such a queue: `socket_copies` and `copy_mismatch`.
Measured on an Intel X550 (ixgbe) under a router between two hosts: ping
through the router 3.75 to 0.16 ms, requests on one connection 220 to 6,119 a
second, bulk TCP 9.3 Gbit/s on either ring with a million super-frames through
the socket queue and no mismatch. On veth, the tests also pass on Linux 5.4,
5.14 (RHEL 9), 5.15, 6.1, 6.12 and 7.0, with no mismatch. Not measured: a
hardware NIC on a kernel other than 6.8. Tests: the slot reader over
rings laid out by hand, including forged headers and a socket queue out of
step; on veth, the conformance suite over the new ring, the offset the kernel
stores a packet at, super-frames whole and chained, jumbo frames in a slot and
through the queue, the VLAN tag restored on both rings, and a flood that
overflows the ring and the socket buffer together with nobody reading, after
which every packet delivered is a packet that was sent and the queue is empty.

**mlx5: IPv6 and TCP are spread across the receive queues.** The receive
group had one hash, over the IPv4 addresses and the UDP ports. A packet with
none of those fields got no hash and went to the first queue, so all IPv6
arrived on one queue: 11.7 Mpps of 111 offered on a 16-queue ConnectX-6. There
is now one hash per kind of packet (IPv4 UDP, IPv4 TCP, other IPv4, IPv6 UDP,
IPv6 TCP, other IPv6) over the same indirection table, and what is not IP
still goes where it went. Measured on that card with 4096 flows: IPv6 UDP 11.7
to 107.7 Mpps of 111.4 offered, IPv4 UDP 122.8 before and after, IPv4 TCP
121.5 and 121.1. A match that names IPv4 addresses, a protocol or ports is
installed exactly as before. Not measured: IPv6 TCP at rate, tunnelled
traffic, ConnectX-5. No test here covers it, because it needs a card.

**dpdk: a receiver that waits with `Poll` no longer allocates per burst.**
`Poll` has to take packets to learn that they are there, and keeps them for
the next `Receive`. `Receive` then gave that array to the caller and started a
new one, so every `Poll` that found a packet allocated. At 15.3 Mpps on a
32-queue forwarder that was about 240 MB/s of garbage, a collection every few
seconds and a burst of drops with each. The queue now keeps a second array
for what `Receive` returns. The contract is unchanged: the slice belongs to
the caller until the next `Receive`. Measured over 30 s on a 100G mlx5 pair:
collections 3 to 0, packets dropped 56,474 to 2,366 and 571. A receiver that
only busy-polls `Receive` never took this path.

**dpdk: arm64.** The backend builds on aarch64 as well as x86-64 -- the tag is
now `(amd64 || arm64)`, the cgo include path picks the right multiarch
directory, and the `#pragma GCC target` that satisfies x86's SSSE3 and RTM
intrinsics is kept away from a compiler that has never heard of them. Nothing
about the mbuf layout is assumed per architecture: the layout test reads every
offset back out of the installed headers with `offsetof`, so a machine whose
DPDK differs fails a test instead of corrupting frames. This is what makes
Graviton measurable with the same tool as everything else.

**dpdk: the driver's own named counters.** `Device.PortXStats` returns
`rte_eth_xstats` -- the counters a PMD publishes beyond the eight generic ones,
including per-queue totals. On EC2 this is the only way to read ENA's shaping
counters (`pps_allowance_exceeded`, `bw_in_allowance_exceeded`,
`conntrack_allowance_exceeded`) from a process that owns the device, because
the kernel driver that answers `ethtool -S` is not attached to it. Values are
placed by the id each one arrives with rather than by position, which is what
`rte_eth_xstats_get` actually promises, and a test transmits frames and checks
the named counter against the generic one to prove it.

## v0.1.7

**netstack: gVisor's TCP/IP stack over every backend.** A new module,
`github.com/atoonk/packetio/netstack`, runs gVisor's netstack on a
`packetio.Device` and hands back `net.Listener` and `net.Conn`: a TCP server
or client in userspace with the kernel nowhere on the path, the same program
on afxdp, dpdk, mlx5 and afpacket. The link endpoint is ported from
go-afxdp's netstack example -- in-place GSO, optional GRO, a learned peer
table, software checksums -- onto packetio's neutral queues: one receive
goroutine per receive queue, gVisor's fifo discipline giving each transmit
queue one writer, frames never held past `Recycle`. The stack runs ARP
itself and seeds its cache from every peer it hears from, which is what
makes one design work on a device the kernel shares (afxdp, mlx5, a tap)
and on one it does not (dpdk on vfio-pci, EC2's ENA); the module README has
the address rule per backend. Verified on a veth pair for afpacket, afxdp
(generic XDP) and dpdk's af_packet vdev: 200 round trips byte-exact, 4 MiB
both ways through GSO, the stack dialling a kernel listener through ARP,
zero drops and zero checksum errors, under the race detector; on an EC2
ENA under dpdk with the kernel gone; and on a ConnectX-6 Dx under mlx5,
the stack owning VLAN 2043 outright. A separate
module because gVisor is large and needs Go 1.26; the root stays at 1.22.
`examples/tcpecho` is the ten-line program with a `-backend` flag. Measured
against the kernel's stack with the same generator: request/response at 64
connections within 3% of the kernel on afxdp at 100G (338k vs 349k req/s),
one-way transmit 84.6 Gbit/s against 93.8, receive 55 against 94; on an
EC2 ENA under dpdk, 105k vs 223k req/s and 7.7 vs 12.4 Gbit/s receive on
four vCPUs. GRO is on by default because of what those runs showed;
bidirectional bulk on upstream gVisor stalls with retransmit timeouts, as
go-afxdp found before its gVisor patches. Those patches are in the
module: `netstack/gvisor` is upstream gVisor at a pinned commit with the
patches applied, trimmed to the 44 packages the stack imports and
rewritten to this import path, generated by `gvisor/import.sh` from `PIN`
and `patches/` and checked against them in CI. A Go `replace` never reaches a
downstream module, so this is the only way `go get` hands out the stack the
numbers were measured with. With the patches and `Config.DirectTx` (no fifo
handoff), request/response beats the kernel at 64 connections on afxdp
(388k vs 349k req/s) and one-way transmit runs at line rate (93.6 of 93.8
Gbit/s). The module README has the tables. The stack is now brought up in
the right order: TCP options before the NIC exists, the NIC created
disabled, address and routes, then enabled, so the receive goroutines never
deliver into a half-configured stack. A review before the first tag fixed
what it found: GRO merged Ethernet padding into the stream (a peer without
TCP timestamps pads every short segment; the endpoint now trims to the IP
length), a fragment's TCP checksum was never verified yet the stack was told
it had been (fragments are dropped; TCP never sends them), the last piece
of a packet spanning frames was parsed as a frame, and the MAC table
learned from any frame with a good checksum and installed the result as a
static neighbor over what the caller had configured. Learning is now
bounded to frames addressed to the stack from its own prefix, `Neighbors`
entries are pinned, and replacements are throttled. `Close` resets open
connections before stopping (peers saw nothing before), a second stack on
one device is refused, a failed queue is reported through `Err` and `Done`,
`TxDropped` counts packets once, and `MTU` is an `int`. A fake device in
the tests runs two stacks against each other with no root. A second review
pass added two patches of its own -- an ARP request was sending six bytes of
recycled buffer as the target link address, since nothing writes that field
and the fork does not zero reused chunks; and a MAC learned while ARP for
that peer was still outstanding aborted the resolution, dropping the packets
queued behind it instead of sending them -- and fixed a third case in the
inline-processing patch, where an error the fast path deferred was dropped
if a user held the endpoint at that moment. On this side of the line, a
transmit queue that takes nothing is backpressure again rather than a device
failure (AF_PACKET reports a full device queue exactly that way), pinned
neighbors are never throttled, GSO is bounded by the smallest transmit
pool so a packet can always fit, and receive checksum offload is claimed
unconditionally because the endpoint verifies every packet it delivers,
which saves the stack a second pass over every byte when GRO is off. A third
round found the rest: a frame claiming a group address as its source could
point a peer's entry at broadcast, quietly copying that peer's traffic to
the whole segment; every ICMP error sent a byte of recycled buffer, which
patch 0013 closes for good by zeroing the header room a packet reserves; a
device that accepted only part of a batch had the cut packet rebuilt and its
frames sent twice, with no progress made; the neighbour table took its lock
on every frame of a forged-source flood, serialising the receive queues; and
an unbounded TxQueueLen was an out-of-memory rather than an error. Alongside
those: GSO is bounded by ring slots and by the smallest segment a peer may
ask for, not by the MTU; the device's own drop counters and the queueing
discipline's are in Stats, where they were invisible before; Accept and the
connections report net.ErrClosed and os.ErrDeadlineExceeded as the net
package does, so an ordinary accept loop ends instead of reporting a
failure; an address that is a network, broadcast, loopback or multicast
address and a MAC that is a group or zero address are refused; and the
endpoint type is unexported, since its exported methods are gVisor's
interface and calling them from outside would take the stack apart.

## v0.1.4

**dpdk: works without an IOMMU -- EC2's ENA, physical addressing, 2 MB
pages.** Every mbuf's `buf_iova` was the region's *virtual* address: the
mempool was populated with the region's VA passed off as its IOVA, which is
right wherever the NIC addresses memory virtually (behind an IOMMU, or
bifurcated) and on an ENA in IOVA=PA mode made the card DMA to physical
addresses that were never the region -- counters advancing, every received
frame zero-filled at the right length, nothing transmitted reaching the
wire. Mempools are now populated by virtual address a page at a time
(`rte_mempool_populate_virt`), so each mbuf carries the address the NIC
really has, and `Open` then checks a sample of them against
`/proc/self/pagemap` and refuses to run if the two disagree. The region is
no longer asked to be physically contiguous, which is what made 16 MB of
frames fail on 2 MB hugepages (`Cannot allocate memory`); either page size
works now. Verified on a `c6i.xlarge`: real bytes on receive, every
transmitted frame seen by the peer, and Teraplane's dataplane answering
pings through it. [dpdk/EC2.md](dpdk/EC2.md) is the setup.

**dpdk: an Open that fails after the port is configured no longer
segfaults in its own cleanup.** `Close` closed the port unconditionally,
and ENA's close walks the queue table and dereferences the queues that were
never set up (`ena_close`, address 0x28). The region and the workers'
placement are now taken before the port is configured, so the only failures
left in that window are queue setup itself, and a device that never got its
queues is left probed -- possibly configured, isolation undone -- rather
than closed or removed; the next `Open` finds it again. The original error
is what the caller sees.

**dpdk: a driver with no promiscuous mode is reported, not refused.** The
ENA has none, and nothing in a VPC would arrive under it anyway. On a device
this process owns outright, `Promiscuous: true` and `WithPromiscuous()` are
accepted, `Info.Promiscuous` says what happened and `Info.Steering` says
why. On a device shared with the kernel it stays `ErrUnsupported`, since
there promiscuous means taking the kernel's traffic.

`examples/dpdk/drop -dump N` prints the first N packets as hex -- the one
check the counters cannot make.

**afpacket: jumbo frames without GSO.** `WithFrameSize` above 2048 was
refused unless `WithGSO` was set, on the belief that the ring's 2048-byte
frame capped a packet. It caps nothing: TPACKET_V3 delivers packets up to
its 64 KiB block, and Receive copies into the region frame anyway. The
ceiling without GSO is now the block, so `WithFrameSize(16384)` carries a
9000-byte MTU whole -- verified over a veth pair at MTU 9000.

**afxdp: Capabilities tell the truth about multi-buffer and frame size.**
Both are now read off the socket (go-afxdp v0.11.2's `Socket.MultiBuffer`
and `Socket.MaxPacket`), so `Capabilities.MultiBuffer` is true however
multi-buffer was asked for -- the new `afxdp.WithMultiBuffer`, `WithXDP`, or
a fleet handed to `NewDevice` -- and `MaxFrameSize` is the largest packet a
frame receives: the frame less the 256 bytes of XDP_PACKET_HEADROOM the
kernel keeps in front of every packet it writes, not the frame itself.

## v0.1.0

**afxdp: small fleets get the fast transmit descriptors - +20-30% on
1-4 queues, inherited from go-afxdp v0.11.0.** mlx5's `xdp_tx_mpwqe`
private flag switches the kernel's XDP transmit path between the same two
descriptor economies this project keeps meeting on the card: copied
multi-packet entries (the kernel default - more CPU per packet, with a 25%
step where an inlined packet crosses from four to five 16-byte slots at
61-byte frames, but a ceiling that multiplies with queues) and pointer
entries (17.5 Mpps per core against 8.5-14.3, no step, walled at ~75 Mpps
device-wide). go-afxdp's Open now makes the queue count's choice: four
queues or fewer turn the flag off while the fleet runs, restored on Close,
reported in Info, `WithoutMPWQETune` to decline; five or more leave the
kernel default, the only way past the wall. Nothing in this repo changed
for it - the wrapper measured 14.4/29.4/60.1 -> **18.7/35.9/71.2 Mpps**
on 1/2/4 queues with an 8-queue fleet untouched at 120.5; receive is
unchanged and low-queue forwarding gains ~16% (28.0 -> 32.7 at two
queues). The flag is driven through the SIOCETHTOOL ioctl directly; no
ethtool binary involved.

The sweep example now closes its device from a signal handler: the
harness kills it mid-window, a signal skips deferred calls, and the leak
put whatever the backend had tuned - NAPI settings then, the mpwqe flag
now - into every arm that followed. That is the mechanism behind the
"leaked NAPI settings" measurement trap this project had recorded twice.

**mlx5: forwarding doubles - the receive ring prefetches every frame it
hands out, and forwarders get the copied-descriptor escape at four
queues.** Eight forwarding workers went from 68.5 to **140.8 Mpps** on a
ConnectX-6 Dx, past the DPDK backend's 126.5 on the same card, with no
options - the ladder is 29.9 / 59.1 / 67.5 / 87.6 / 101.1 / 140.8 on
1/2/3/4/6/8 cores. Two mechanisms, both found by measurement:

- *The frames were cache-cold.* Inbound DMA lands in memory on hosts
  without a cache-placement path (this EPYC among them), so a forwarder's
  first read of each arriving frame stalled for the full memory latency,
  packet after packet - `perf` showed 37% of all cycles inside the
  16-instruction header parse, instructions per packet flat while cycles
  tripled with worker count. DPDK's PMD and VPP's rdma plugin both hide
  that latency with software prefetch; the receive ring now does the
  same - one `PREFETCHT0` per completion consumed, so the walk itself
  paces the hints and the misses overlap. The control: the same hint added
  to the DPDK backend's loop moved it 2%, because its PMD already does
  this. Receive-only is unregressed (44.1 / 144.7 Mpps at 1 / 8 queues).
- *The ~76 Mpps pointer wall governs forwarders too.* Every pointer-mode
  forwarding ladder capped near 70 regardless of workers; the drop
  accounting put the loss at the full transmit ring, not the parse. The
  auto-copy default (copied entries, four rings per queue) now extends to
  devices with receive queues from four transmit queues up - the measured
  crossover: at three queues copied ties pointer (64 vs 65), at four it
  wins (80.0 vs 69.8). One to three queues stay pointer, where they win.

The same prefetch was measured on the AF_XDP backend and does not
transfer: its forwarding is bounded by the kernel transmit drain (a third
of parsed packets die at a full tx ring), not by cold frames. The sweep
example grew the drop accounting (`DIAG taken/sent/parse_drop/tx_full`),
a `-prefetch` A/B flag, and `-completion-every`. This also settles the
DPDK backend's own forwarding shape - flat near 60 until eight queues,
126.5 at eight - as its PMD's `txqs_min_inline` switch, the same wall
escaped the same way.

**afxdp: receive-only no longer dies at scale - line rate on 8 queues.**
The backend's Fill posted descriptors but never woke a parked driver.
go-afxdp only issues the receive wakeup inside Poll, and the packetio
contract is Fill/Receive with no Poll, so with need-wakeup on, any queue
whose NAPI loop completed parked forever: instrumentation showed seven of
eight queues taking exactly their initial 1,024 frames and then nothing:
rx_kicks 0, fill rings provably full, 2.5 billion rx_out_of_buffer drops
in one window, queue 0 alone kept alive by stray kernel-bound traffic.
Forwarding masked it completely, because transmit's own wakeup drives the
same NAPI. The fix is three lines: Fill now checks NeedsWakeupRx (one
atomic load) and calls WakeupRx when the driver parked; rx_kicks and
rx_fill_ring_empty ride Stats().Backend so the next regression is visible
in counters. Measured before/after at 8 queues under a 148.8 Mpps flood:
11.5 → **148.8 Mpps, line rate**, and the full ladder is monotonic where
it previously fell from 37 to 5.9. go-afxdp's own drop example matches
the fixed numbers on the same arms, forwarding is unchanged, and XSK busy
polling measured worse and stays off. The receive sweep harness also now
sets the RSS indirection table (`ethtool -X equal N`) alongside `-L`,
reads both back, and never swallows ethtool's stderr - the silent-failure
trap the project's own notes had recorded twice.

**dpdk: the same treatment, the same day.** On a Mellanox PMD a
transmit-only device opened with two or more queues backs each `TxQueue`
with four hardware send queues - each ring a full unit of PMD queue,
mempool and frame slice, so ownership stays provable per ring and `Free`
routes every frame home by address. Measured with no options, one
goroutine per queue: 55.5 / 105.0 / **148.8 Mpps - line rate - on 1/2/3
cores**, where the old default needed sixteen. Non-Mellanox PMDs keep one
ring (no per-queue ceiling to escape); `WithRingsPerQueue` overrides;
receive and forwarding are untouched and re-measured unchanged;
conformance green on net_null, a veth and the real port.

**mlx5: one transmit queue is now worth one core, and line rate is the
default.** The card drains copied multi-packet entries at ~17 Mpps per send
queue - a quarter of what one core produces - so reaching 64-byte line rate
used to take benchmark folklore: sixteen queues, four per goroutine,
hand-rolled round-robin, and knowing to ask for `WithMultiPacket`. All of
that moved into the backend. A `TxQueue` may now be backed by several
hardware rings that `Transmit` deals batches over; a transmit-only device
opened with two or more queues switches to copied entries by itself and
backs each queue with four rings; and the region is sized from the queues
unless `WithFrames` pins it. Measured with no options, one goroutine per
queue: 67.2 / 100.5 / 147.1 / **148.8 Mpps - line rate - on 1/2/3/4 cores**,
`examples/blast -queues 4` included. Pointer mode, single-queue devices and
forwarders (devices with receive queues) are unchanged, re-validated:
conformance green on the real port, receive 46.2 and 146.5 Mpps on 1 and 8
queues, forwarding 29.7 and 58.4 on 1 and 2. `WithMultiPacket`,
`WithoutMultiPacket` and the new `WithRingsPerQueue` override every part of
the choice, and `Info.RingsPerQueue` reports it. DPDK measures the same
148.8 on 4 cores when a worker drives four of its queues; giving it the
same default is a known follow-up.

**The backends now spell the common options the same way.** The AF_XDP
backend named only `WithSteering` and `WithXDP`, so everything else had to be
written in go-afxdp's vocabulary and imported from that package:
`afxdp.WithXDP(xdp.WithQueues(4))` where the DPDK backend said
`dpdk.WithQueues(4)`. It now names `WithQueues`, `WithFrames`,
`WithFrameSize`, `WithAffinity` and `WithoutAffinity` itself, translating
each to its go-afxdp equivalent, and `mlx5` gains the `WithQueues` shorthand
the other backends already had. `WithXDP` remains the escape hatch for
AF_XDP-specific knobs, the way `WithDevArgs` is for DPDK.

No default changes, which is the point: a device opened with no options still
gets go-afxdp's automatic frame geometry, every queue bound, the driver's
interrupt tuning, and each worker placed beside its queue's interrupt. Checked
on the ConnectX rig - `afxdp.WithQueues(4)` and
`afxdp.WithXDP(xdp.WithQueues(4))` place workers on the identical processors
(0, 5, 7, 10), `WithAffinity(10,11)` lands exactly there, and
`WithoutAffinity()` places nothing.

Fixes from an external code review, with thanks. Two were real defects:

- **`Stats()` and `Err()` are now safe from a monitoring goroutine on every
  backend, and the interface says so.** dpdk, AF_PACKET and AF_XDP kept plain
  counters that the examples' own report loops were reading while the workers
  wrote them - a data race. Every value the two calls read is now atomic,
  updated once per batch, never per packet (the arrangement mlx5 already ran
  at line rate). That includes the gauges, which were easy to miss: dpdk's
  in-flight and outstanding counts, AF_PACKET's pending length, and mlx5's
  own `outstanding`, which had the same flaw in miniature. New tests drive a
  queue while another goroutine reads Stats, so the property is now enforced
  by `-race` on every CI run rather than by review.
- **A DPDK ownership violation now latches `ErrQueueFailed`.** An address
  from outside the region, or a free that did not fit the returned ring,
  means the backend can no longer prove where every frame is. The queue used
  to count the event and carry on with `Err() == nil` while quietly running
  short. It now fails permanently and refuses further work, which is the
  rule mlx5 already followed.

And the smaller corrections:

- `Capabilities.KernelCoexistence` says whether the kernel keeps its own
  interface to the device while it is open - true everywhere except DPDK on
  a vfio-pci device, and a property of the opened device, not the backend.
  The SteeringFilter and README steering docs now say which promise holds
  where.
- Truthful capabilities in the dpdk backend: `MaxQueues` is now the lower of
  the backend's ceiling and the device's own, and `ZeroCopy` is false on
  net_af_packet, which copies.
- The dpdk build tags now say `amd64`, which was already true of the cgo
  layer; arm64 can be added deliberately rather than failing mid-compile.
- DPDK frame division: when frames do not divide evenly by queues, the
  remainder is distributed to the first queues instead of the last few
  frames of the region belonging to nobody.
- Docs caught up with the fourth backend: "no copies" is now qualified
  (AF_PACKET copies by design, and says so), and dpdk appears in doc.go's
  backend list, the `Capabilities.Backend` values and the README steering
  section.

The first release. Nothing has been published before it, so there is nothing
to be compatible with; the rest of this entry is what the release contains and
what was verified.

### What it is

One API - `Device`, `TxQueue`, `RxQueue`, `Region`, `Desc` - over four
backends:

- **mlx5**: mlx5 Direct Verbs. The card's queue memory and doorbell are
  mapped into the process; there is no kernel in the packet path and no library
  call per packet. Needs a ConnectX or BlueField, cgo, and rdma-core.
- **afxdp**: AF_XDP over `github.com/atoonk/go-afxdp`. Works on any driver with
  XDP support.
- **dpdk**: a poll-mode driver running in this process, for cards with no
  native driver here. Not a DPDK application: the workers are Go goroutines,
  not lcores, and the only cgo crossings on the packet path are one burst in
  and one burst out. packetio's frame region *is* the driver's mempool, through
  a custom mempool operator, so nothing is copied and no mbuf is allocated per
  packet. Behind the `dpdk` build tag; needs libdpdk and hugepages.
- **afpacket**: TPACKET_V3 mmap ring in, batched `sendmmsg` out. Needs nothing
  and runs anywhere, including a laptop and a veth pair.

`SteeringFilter` says which packets a backend should take away from the kernel,
in one vocabulary that means the same thing on hardware flow rules and in an
eBPF program. A backend that cannot express a match refuses it at `Open` rather
than installing a wider one. AF_PACKET has no steering at all, because it is a
tap and the kernel sees every packet whatever a socket takes.

`dpdk/README.md` covers the DPDK backend's setup and its device-ownership
model.

`BACKENDS.md` is the contract a backend must honour. `internal/conform` is that
contract as a runnable suite; `PACKETIO_CONFORM_REQUIRED=1` turns "cannot open a
device" from a skip into a failure, so a backend whose opener is broken says so
instead of quietly reporting nothing.

### Measured

On a ConnectX-6 Dx at 100 Gbit/s, 64-byte frames unless stated.

| | |
| --- | --- |
| mlx5 transmit | 66 Mpps a core, 72.6 cycles a packet, one queue; line rate on four cores with sixteen copied-mode queues |
| mlx5 receive | 44.1 Mpps a core; 147.2 Mpps on eight cores, within 1% of line rate |
| afxdp transmit | 8.5 Mpps a core |
| afpacket transmit | 0.96 Mpps a socket, measured once |
| dpdk on mlx5, transmit | 57.2 Mpps a core, one queue |
| dpdk on mlx5, receive | 46.3 Mpps a core; line rate on eight cores |
| dpdk on ixgbe (X550), transmit | 13.8 Mpps, near the 10G line rate |

Receive cost depends heavily on offered load - 968 cycles a packet at 5 Mpps
offered against 66 at line rate - so every receive figure in this repository
records the conditions it was taken under. Quote cycles a packet, not a rate:
the same binary measures 132 to 147 Mpps on this machine depending on which
cores the scheduler boosts.

### The transmit descriptor change of 28 August

The mlx5 transmit path originally copied every packet into its multi-packet
descriptor. That reasoning - sparing the card a fetch - measured wrong: the
card drains pointer descriptors three times faster, and DPDK's own driver on
the same port proved it. Multi-packet descriptors now point at their packets
by default, which took one queue on one core from 16.8 to 66.3 Mpps.

The card has two distinct ceilings, both measured and verified: pointer descriptors stop at ~76 Mpps for the
whole device (a per-packet gather limit - the same at 128-byte frames), copied
ones at ~17 Mpps per queue but multiplying with queue count. So the default is
pointers, and small-frame line rate is the one configuration that wants
`WithMultiPacket` plus at least twelve queues - 148.8 Mpps on four cores,
reproduced on the current code.

### Known limits

- mlx5 receive does not reach line rate at any queue count; eight queues is the
  plateau and sixteen is worse.
- AF_XDP receive on a tagged interface needs the VLAN id registered with the
  kernel, or `rx-vlan-filter` off. The card drops an unregistered tag before the
  XDP program runs, and the symptom is zero packets with no error.
- AF_XDP steering cannot match a VLAN id or a destination MAC, and refuses
  rather than installing something wider.
- `Reclaim` on AF_XDP returns nothing: the backend cannot name the frames it
  reclaimed. `Capabilities().HandsBackFrames` says so.
- IPv6 steering on mlx5 is refused; the card can do it, nothing needed it yet.
- afpacket receive has never been benchmarked.
- The Intel X550 was recorded here as unable to receive under DPDK. That was
  wrong: it receives, and the earlier attempts were sending untagged frames on
  a link that carries tagged ones. Transmit and receive both work.
- DPDK completions arrive on the driver's schedule, not per batch: mlx5 asks
  for one only every 32 packets, so a smaller trailing batch stays with the
  driver until more is sent. `NumInFlight` reports it and it is not a leak.
- DPDK receive on a Mellanox card runs the scalar path: the vectorised one
  assumes a stock mempool and stalls on this one, so `rx_vec_en=0` is applied
  automatically.
- DPDK carries offload metadata outbound only - checksums and TCP segmentation
  on transmit - so `Capabilities().Offload` is false. There is no LRO.
- DPDK has no interrupt-driven `Poll`, no scatter, and no secondary processes.

### A note on the free list

`internal/pool` catches a frame returned twice only in a build tagged
`packetio_checked`, which the tests use. Always-on are the checks that matter
for memory safety and cost nothing: a frame outside the pool, an address that is
not a frame start, a push past capacity. The guard that stops a bad descriptor
reaching the card is in the mlx5 backend and is never compiled out. See
`internal/pool/check_off.go` for the measurement behind that split.

**afpacket: a super-frame's checksum is left alone.** Reported by a forwarder
integrating this backend. The receive path finished any partial checksum it
was handed, keyed only on NEEDS_CSUM, so a GRO'd TCP super-frame -- which
carries NEEDS_CSUM *and* a GSO type -- had its pseudo-header partial replaced
by a sum over the whole 64 KB. That partial is what the segmenter computes
each segment's checksum from, so every segment then went out with a checksum
for bytes it did not contain: the far end dropped all of them and no counter
moved. Completion now skips segmented frames, which is what the kernel's own
transmit path does and for the same reason.

Two more of the same family, found while confirming it. A frame that IS
completed now has NEEDS_CSUM cleared -- the flag means somebody downstream
must finish the sum, and after completion nobody does, so a forwarder passing
the metadata back to the kernel had it completed a second time over a field
holding the finished sum. And the VLAN reinsertion shifted hdr_len only when
NEEDS_CSUM was set, though the kernel accepts a segmented frame without it
(virtio_net_hdr_to_skb dissects the flow to find the transport header
instead); the two offsets now move independently.

The reported mechanism in the length bound was slightly different in
practice, and worse. The bound stops the sum at the end of the IP payload so
that a short frame's Ethernet padding is not summed, and it was believed
whatever it said. A length field that stops short of the frame does not
always mean padding: above 65535 the kernel writes the low bits of a number
that does not fit, and a sender can simply put a small number there. Either
way the range can end before the checksum field it is completing, so the
partial is never counted and the answer is confidently wrong -- and the frame
is then marked complete, so nothing downstream can tell. Measured at 50 bytes
summed out of a 65,620-byte frame, and at a 60-byte frame whose checksum came
out 0x3937 instead of 0x24fc. The field is now believed only where it could
be telling the truth: it must leave the checksum field inside the range, and
it may stop short of the frame only by as much as padding to the Ethernet
minimum would explain.

And one found while confirming the above, which nobody had reported: the bound
that stops the sum at the end of the IP payload looked for the packet type at
byte 12, where a tagged frame has the tag the kernel stripped and this backend
put back. The type was found on no tagged frame, the bound turned itself off,
and the Ethernet padding of every short tagged frame went into its checksum.
It hid because a ones-complement sum cannot see padding of zeroes or of all
ones, which is most padding; only a sender leaving other bytes behind shows it.
The type is now found by stepping over the tags, single or stacked.

**afpacket: a packet may now be several frames.** A forwarder that carries a
coalesced super-frame as a chain of pool buffers had to copy it into one
contiguous frame to transmit it, because this backend took one frame per
packet. Measured by the forwarder that hit it: 14.4 -> 12.2 Gbit/s and 48% ->
79% of a core on segmentation-offloaded TCP, all of it two 64 KB copies per
super-frame -- an arithmetic prediction of 30 points of a core against 31
measured.

Transmit now takes a packet as several descriptors, each but the last marked
`OptContinued`, and builds one message with an iovec per frame, so the kernel
gathers straight out of the region. The mechanism was already there: sendmmsg
takes a scatter list and GSO mode was already using two iovecs for the virtio
header and the frame.

The contract, which the other backends will follow when they gain this:
metadata belongs to the packet rather than to a frame of it, so an `Offload`
rides the first descriptor, the continuations carry none, and it is validated
against the packet's whole length -- with 2 KB frames every real super-frame's
csum_start is past the first one. `Transmit`'s prefix is now a prefix of whole
packets as well as of frames, because half a packet is not a shorter packet.
A chain that runs off the end of a batch is refused rather than half-sent.

And `WithGSO` no longer forces 64 KB frames on every device. That size is a
RECEIVE requirement -- a super-frame arrives whole and has to land in one
frame -- and applying it to transmit made the feature above worth nothing to
the caller who asked for it: their bytes already sat in 2 KB buffers, so
chaining into 64 KB frames meant copying every one of them first, which is
the copy being removed. A transmit-only device may now use any frame size and
chain, and a receiving one still needs the room. Sizing is settled once all
the options have run rather than inside `WithGSO`'s own closure, so neither
the frame size nor the frame count depends on the order the options were
listed in.

`Capabilities.MultiBuffer` follows `WithMultiBuffer`, which is what turns the
receive half on. The single-frame path is untouched and
measured unchanged (0.42 Mpps either side); a queue that never sends a chain
allocates none of the scratch.

**afpacket: a received packet may span several frames.** `WithMultiBuffer`
lays a packet too big for one frame across as many as it takes, marking every
one but the last `OptContinued`, instead of counting it oversize and dropping
it. With the transmit side above, a packet now crosses this backend without
ever being made contiguous: the ring is copied straight into the caller's
buffers and those same buffers become the iovecs on the way out.

The measurement that asked for it is worth recording for its own sake. It was
first reported as worth nothing -- 0.5% -- and the retraction was wrong: that
run had CPU to spare, and a copy costs nothing while a core is idle. Saturated,
the same path was 28% down, in one symbol: runtime.memmove at 845k cycles per
Mbit against a native path's 278k, three copies against one. Any measurement of
a change that removes copying has to run the machine out of headroom, or it
measures the wrong thing and says so confidently.

Off by default, and free when off: a caller that does not ask keeps the old
behaviour, the ring never takes the branch, and receive measured 0.38 Mpps
either side of the change.

A packet is handed over whole or not at all, never in pieces, and which of
those happens depends on what ran out. Frames momentarily gone, or a full
batch, leaves the packet in the ring for the next call. A packet needing more
slots than the caller's whole `max` is dropped and counted instead: no call of
that size could ever take it, and retrying it forever would stop the queue.
So a receiving caller sizes its batch for its traffic -- at least
`ceil(largest packet / MaxFrameSize)`, which is 33 for 64 KB super-frames over
2 KB frames -- and `Backend["batch_too_small"]` reports the drops a bigger
batch would have prevented, separately from genuine oversize.

**afpacket: send from your own memory.** `TransmitGather` takes a packet as
slices the caller owns, gathers them into one message, and returns -- no frame
from the pool, nothing pending, nothing to reclaim. It can exist because
AF_PACKET transmit is synchronous: the kernel copies into an skb before
sendmmsg returns, so there is no window in which anything reads the caller's
bytes. Copying them into the region first would protect against a device
reading them later, and here none does, which makes it a copy of every byte
for nothing.

That copy was a third of the excess a forwarder measured against its native
backend on offloaded traffic. `Capabilities.GatherTx` reports it, and it is
false everywhere a NIC does its own fetching: there the memory must be
registered with the device first, which is what a Region is. This is the one
optional interface that steps outside the frame-ownership model, and it does
so only because there is no ownership to hand over.

Also: `WithGSO` with receive queues and small frames is no longer refused when
`WithMultiBuffer` is set. A super-frame needs somewhere whole to go, and a
chain of small frames is somewhere -- refusing it refused the one
configuration receive chains exist for.

And the loan a receive queue makes is now written down rather than implied: a
frame handed out by `Receive` is the caller's until `Recycle`, no later
`Receive` or `Fill` touches it, and `Region.Bytes` is one mapping for the life
of the device. A forwarder carrying received frames through its own graph
depends on that, and a backend breaking it would not produce an error -- it
would produce a packet that changed while somebody was reading it.
