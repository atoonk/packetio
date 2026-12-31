/* An arena: frames that several ports receive into and send from. First its memory and its life: a stack in
 * place of the two rings of shim.h, who may touch it, the mark that ends it, and who has each frame. Then the
 * calls that receive and send packets. Go's side is arena.go and arena_packet.go.
 *
 * The stack is not safe for two threads, and a lock would hide the mistake: a driver that
 * frees on a thread of its own breaks what everything else here relies on. So there is one
 * holder at a time, and whatever comes from anywhere else ends the arena.
 *
 * Nothing from DPDK in here, as in shim.h. */

#ifndef PACKETIO_DPDK_ARENA_H
#define PACKETIO_DPDK_ARENA_H

#include <stddef.h>
#include <stdint.h>

/* A frame has one owner, and a byte says who. Every step from one to the next is checked, always:
 * a frame with two owners would send one customer's packet to another, and no counter would
 * show it. These are all the steps, and what is looked at in each. TestArenaTable reads this table and does
 * each of them with a frame of which one thing is wrong.
 *
 *	step       address owner refcnt segs next pool direct buf_addr length
 *	built         x      x     a     a    a    a     a       a       -
 *	lent          b      x     c     c    c    c     c       c       -
 *	delivered     x      x     x     x    x    x     x       x       x
 *	dropped       x      x     x     d    d    x     x       x       -
 *	freed         x      x     x     x    x    x     x       x       -
 *	refused       x      x     x     x    x    x     x       x       e
 *	taken         b      x     x     x    x    x     x       x       -
 *	sent          x      x     x     x    g    g     g       g       f
 *	released      x      x     x     x    x    x     x       x       -
 *	recovered     x      x     x     x    x    x     x       x       -
 *
 * The steps:
 *	built      the mempool library puts each frame on the stack    nobody -> pool
 *	lent       the driver takes a buffer to receive into           pool -> receive queue
 *	delivered  it returns a packet from a receive                  that receive queue -> caller
 *	dropped    each buffer of a packet that is empty or has several that receive queue -> pool
 *	freed      the driver gives a buffer back, sent or unused      a queue of the port -> pool
 *	refused    a send does not take the packet                     that send queue -> caller
 *	taken      the caller takes a free frame                       pool -> caller
 *	sent       the caller sends                                    caller -> send queue
 *	released   the caller frees                                    caller -> pool
 *	recovered  the caller has lost track of it, after a panic      caller -> pool
 *
 * What is looked at: the address is the start of one of the arena's mbufs, and in a refused send the one that
 * was there before. For the caller's steps it is the number of a frame. The owner is as above. refcnt is 1, segs
 * is 1 and next is NULL. pool is the arena's. direct: the flags do not say that the data is in another buffer.
 * buf_addr is the frame's own buffer. length: the packet is in the buffer, and pkt_len is data_len.
 *
 * A receive may free only receive buffers of its port, and a send only what the port has sent, on any of its
 * queues. Setting a port up, stopping and closing it may free both.
 *
 * What is not looked at, and what goes unseen by that:
 *	-  There is no packet, or it does not matter any more.
 *	a  The mbufs are written after this step. pio_arena_new looks at all of them when they are, and once.
 *	b  The arena takes the number from its own stack. An audit looks at that.
 *	c  All of it was right when the frame came to the stack, and nobody has had it since. A driver that writes
 *	   to an mbuf after it has freed it is not seen here. segs and refcnt are written, the others are seen at
 *	   the next step.
 *	d  They hold the packet together: there have to be as many buffers as segs says. Then both are written.
 *	e  The next send writes them, and the flags.
 *	f  It is the caller's entry that has to be right. Such a packet is no fault: see pio_arena_send.
 *	g  All of it was right when the caller got the frame, and nobody has had it since. A driver that writes to it
 *	   all the same is seen by the step that ends the send. refcnt and segs are in the line that a send
 *	   writes anyway.
 *
 * What no step can find:
 *	- a driver that frees a frame once too often, when the frame has come back to the same kind of queue of the
 *	  same port in between. Sent, freed, sent again by any queue of that port, and freed for the first time
 *	  once more: DPDK does not say which of the two sends is meant. It is the same with a buffer that a
 *	  receive gives back twice and takes in between, and in a call that stops or closes a port for both kinds.
 *	- a card that writes to a buffer, or reads it, after its driver has given it back
 *	- a buf_iova or buf_len that a driver has changed and buf_addr has not */
enum { PIO_OWNER_POOL = 1, PIO_OWNER_CALLER, PIO_OWNER_QUEUE }; /* this and up: queues. 0 is nobody. */
/* Another owner that is not a queue also has to be known to recover and audit, and to ownerText in Go. */
#define PIO_ARENA_QUEUES (256 - PIO_OWNER_QUEUE)

#define PIO_ARENA_PORTS 64 /* ports that use one arena */
#define PIO_HOLD_MOST   64 /* arenas that one port uses */

/* Why an arena ended. Go has a text for each. */
enum {
	PIO_FAULT_FREE = 1,  /* a driver freed on a thread that does not hold the arena */
	PIO_FAULT_TAKE,      /* a driver took buffers on such a thread */
	PIO_FAULT_BUSY,      /* two calls held the arena at once */
	PIO_FAULT_OVER,      /* a queue has more than was booked for it */
	PIO_FAULT_ALIEN,     /* a driver came with what is not one of the arena's frames */
	PIO_FAULT_EXTRA,     /* a driver freed a frame that it did not have, or not in this call, or when it lacked some */
	PIO_FAULT_MISSING,   /* a port is closed and has not freed everything */
	PIO_FAULT_CENSUS,    /* the frames do not add up */
	PIO_FAULT_RETIRED,   /* Go's decision */
	PIO_FAULT_GAVE,      /* a driver delivered a frame that was not in that queue */
	PIO_FAULT_SHARED,    /* an mbuf's reference count is not 1. This and the next six are of the table above */
	PIO_FAULT_COUNT,     /* a driver did more packets than it was asked to */
	PIO_FAULT_REFUSED,   /* a driver changed or freed what it did not take */
	PIO_FAULT_SENT,      /* the caller sent a frame that it did not have */
	PIO_FAULT_FREED,     /* the caller freed a frame that it did not have */
	PIO_FAULT_KEPT,      /* after a panic the caller named a frame that it did not have */
	PIO_FAULT_STACK,     /* a frame on the stack was not free */
	PIO_FAULT_TOOK,      /* a driver took a receive buffer during a send */
	PIO_FAULT_SEGS,      /* segs is not 1, or not the number of a packet's buffers */
	PIO_FAULT_NEXT,      /* there is another mbuf behind it */
	PIO_FAULT_POOL,      /* it is of another mempool */
	PIO_FAULT_ELSEWHERE, /* its data is in another buffer */
	PIO_FAULT_BUFFER,    /* its buffer is not the frame's */
	PIO_FAULT_LENGTH,    /* the packet is not in the buffer, or its two lengths differ */
	PIO_FAULT_GONE,      /* the port was closed by somebody else, and its number may be another device's */
	PIO_FAULTS           /* how many there are, and one */
};

/* What the holder does. Go has a text for each of these, too. */
enum {
	PIO_DOING_BUILD = 1, PIO_DOING_BOOK, PIO_DOING_CONFIGURE, PIO_DOING_SETUP, PIO_DOING_START,
	PIO_DOING_STOP, PIO_DOING_CLOSE, PIO_DOING_REMOVE, PIO_DOING_CHECK, PIO_DOING_TEST,
	PIO_DOING_RECEIVE, PIO_DOING_SEND, PIO_DOING_ALLOC, PIO_DOING_RELEASE, PIO_DOING_RECOVER,
	PIO_DOINGS /* how many there are, and one */
};

/* A fault is one number, so that it is published in one step and whoever sees it can read
 * all of it: the reason, what was being done, the port, and the frame with the owner it had. The first one
 * stays. */
#define PIO_FAULT_REASON(f) ((uint32_t)((f) >> 56))
#define PIO_FAULT_OWNER(f)  ((uint32_t)((f) >> 24 & 0xff))
#define PIO_FAULT_FRAME(f)  ((uint32_t)((f) & 0xffffff))
#define PIO_NO_PORT  0xffffu
#define PIO_NO_FRAME 0xffffffu /* so an arena has fewer */

struct pio_arena;

/* pio_arena_new builds the mempool over frames that start at vaddr, and has every frame on
 * the stack. pio_arena_free gives both back: only after pio_arena_check. */
int pio_arena_new(const char *name, void *vaddr, uint64_t page_size, uint32_t n, uint32_t stride,
		  uint32_t room, int socket, void **mp, struct pio_arena **a, char *err, size_t errlen);
void pio_arena_free(void *mp, struct pio_arena *a);

/* pio_arena_book gives a port a place, or returns -1 if there is none, and -2 if there are not
 * enough numbers for its queues. rx_most is how many frames its receive queue may have at once,
 * and 0 if it has none here: a port has one at most. tx_most is the same for each of its ntx send
 * queues; during a burst such a queue may have a batch more. Their numbers go into rx and tx.
 * pio_arena_unbook takes that back once the port is closed. They and pio_arena_check, which
 * wants every frame on the stack exactly once, return the arena's fault, or 0. */
int pio_arena_book(struct pio_arena *a, uint16_t port, uint32_t rx_most, uint32_t ntx, uint32_t tx_most,
		   uint8_t *rx, uint8_t *tx);
uint64_t pio_arena_unbook(struct pio_arena *a, uint32_t place);
/* kept is how many frames the caller still has, if all others are there. That is no fault. */
uint64_t pio_arena_check(struct pio_arena *a, uint32_t *kept);

int pio_simd_bits(void);

/* pio_arena_fault may be called on any thread. So may pio_arena_retire, which ends the arena
 * and returns the first fault, whoever's that is. No call for packets or frames that begins after it touches
 * the arena or asks a driver for anything. One that is under way may finish the burst it is in, and returns the
 * fault. */
uint64_t pio_arena_fault(struct pio_arena *a);
uint64_t pio_arena_retire(struct pio_arena *a, uint16_t port);
uint32_t pio_arena_level(const struct pio_arena *a);

/* Around every call that may have a driver take or free buffers, on the thread that makes it.
 * begin takes all n arenas or none, and returns 0 or the fault of the one it could not have.
 * end returns the first fault that one of them has by then, or 0. */
uint64_t pio_hold_begin(struct pio_arena *const *a, const uint32_t *place, uint32_t n, uint32_t doing,
			uint16_t port);
uint64_t pio_hold_end(void);

/* ---- packets
 *
 * Each of these holds the arena for as long as it takes, and only this one: the port's queues in other
 * arenas are other workers'. An arena that has ended is left alone. fault is the arena's fault, or 0.
 * With a fault nothing of the call counts, and no frame may be used again. The owners, the counts and the stack
 * still agree after one, and say who has which frame. */

/* Packets that a driver is asked for at once, at most. A queue may ask for fewer, but only for a multiple of
 * PIO_ARENA_STEP: some drivers round what they are asked for down to a multiple of 4 or 8. */
#define PIO_ARENA_BURST 32
#define PIO_ARENA_STEP  8
/* The shortest packet that every driver sends. For i40e and ice a shorter one is malicious, and stops the queue. */
#define PIO_ARENA_LEAST 17
#define PIO_ARENA_BATCH 256 /* packets that are sent at once, at most */

/* What the card says about a packet that it received: the bits of the same names in packetio. */
#define PIO_PACKET_CHECKSUM_OK    (1u << 1)
#define PIO_PACKET_L3_CHECKSUM_OK (1u << 2)

/* Where the packet in a frame is. The arena has a table of these, one for each frame, and packets go to
 * and fro as numbers of frames. A receive writes the whole entry, a send reads offset and length. */
struct pio_packet {
	uint16_t offset;  /* from the start of the frame's buffer */
	uint16_t length;
	uint16_t tag;     /* the receive queue's */
	uint16_t options; /* what the card says, if the queue asks for it, or 0 */
	uint64_t user;    /* 0. As long as the caller has the frame, tag, options and user are its own */
};

struct pio_packet *pio_arena_packets(struct pio_arena *a);

/* A hardware queue to receive from and one to send to, with their numbers as an owner. They are two types, so
 * that a call with the wrong one does not compile. */
struct pio_arena_rx {
	struct pio_arena *a;
	uint32_t place;
	uint16_t port, queue;
	uint8_t owner;
	uint8_t checksums; /* whether each entry says what the card found */
	uint16_t tag;      /* for each packet that is received */
	uint16_t burst;    /* packets that the driver is asked for at once */
	uintptr_t life;    /* what pio_port_lives returns, or 0. As a pointer Go would look at the queue in every call */
	uint64_t was;
	uint64_t dropped;  /* packets that were not one buffer with something in it. Of a call with a fault those that
			    * were looked at before it */
};
struct pio_arena_tx {
	struct pio_arena *a;
	uint32_t place;
	uint16_t port, queue;
	uint8_t owner;
	uint32_t longest; /* packet that the port sends */
	uintptr_t life;
	uint64_t was;
};

/* What became of a call. It is returned and not left in the queue or the arena, so that a call on a wrong
 * thread, which has to fail, does not write to what the right one is reading. */
struct pio_arena_result {
	uint32_t n;     /* packets or frames. 0 after a fault, as are bad and bytes */
	uint32_t bad;   /* of a send: the entry that cannot be sent, plus one. 0 for none */
	uint64_t bytes; /* of the packets that were received or sent */
	uint64_t fault;
};

/* Receives until a burst of the driver lacks more than three packets, and asks it for most packets at most, in whole bursts.
 * Those that are dropped count, so that a driver that has nothing else does not keep the caller. frames has
 * room for most. */
struct pio_arena_result pio_arena_receive(struct pio_arena_rx *q, uint32_t *frames, uint32_t most);

/* Sends the first of the n packets, and returns how many. The others are the caller's as before. If
 * one of them cannot be sent as it is described, none is sent, and bad says which. */
struct pio_arena_result pio_arena_send(struct pio_arena_tx *q, const uint32_t *frames, uint32_t n);

/* Frames for the caller, up to n, and back. A frame that it gets has no packet: its length is 0. */
struct pio_arena_result pio_arena_alloc(struct pio_arena *a, uint32_t *frames, uint32_t n);
uint64_t pio_arena_release(struct pio_arena *a, const uint32_t *frames, uint32_t n);

/* After a panic: frees all that the caller has except for these n, and returns how many that were. */
struct pio_arena_result pio_arena_recover(struct pio_arena *a, const uint32_t *kept, uint32_t n);

/* Compares every count with the owners, and looks at every frame on the stack. For tests and the
 * checked build. The other two are for tests: how many frames a queue has, and every frame's owner. */
uint64_t pio_arena_audit(struct pio_arena *a);
uint32_t pio_arena_out(struct pio_arena *a, uint8_t owner);
uint8_t *pio_arena_owners(struct pio_arena *a);

#endif
