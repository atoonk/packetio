#ifndef PACKETIO_DPDK_BURST_H
#define PACKETIO_DPDK_BURST_H

/* The per-packet loops of the packet path that are worth having in C: a burst
 * crosses into C once anyway, and a loop on this side of that call does its
 * loads and stores without a bounds check on each.
 *
 * No DPDK types here, so that cgo does not have to read DPDK's headers. */

#include <stdint.h>

/* pio_desc is packetio.Desc, field for field. burst.go compares the size and
 * the place of each field, and does not compile if one differs. */
struct pio_desc {
	uint64_t addr;
	uint32_t len;
	uint32_t options;
};

/* pio_frames is where the frames are and what is in one. */
struct pio_frames {
	uint64_t region;     /* address of the frame memory, and its length */
	uint64_t region_len;
	uint64_t stride;     /* from one frame to the next */
	uint64_t inv;        /* its reciprocal, or zero where it is a power of two */
	uint32_t mbuf_off;   /* the mbuf, from the start of a frame */
	uint32_t buf_off;    /* the data buffer, from the start of a frame */
	uint32_t buf_len;    /* which may stop short of the next frame */
};

/* Finds out whether an offset is exactly the start of one of n frames, without looking for
 * the frame. stride is odd << shift. An offset times the inverse of odd, turned right by
 * shift, is offset / stride if that is whole, and otherwise no less than 2^64 / stride. So
 * one compare with n is enough, also for an offset that went below zero. */
struct pio_starts {
	uint64_t inv;
	uint32_t n, shift; /* a mempool has no more than 2^32 - 1 objects */
};

/* For len bytes of frames. stride is not 0, and len is a whole number of frames, as every
 * queue has them. */
static inline struct pio_starts pio_starts_of(uint64_t stride, uint64_t len)
{
	struct pio_starts s;
	uint64_t odd;
	int i;

	s.shift = __builtin_ctzll(stride);
	odd = stride >> s.shift;
	s.inv = odd * 3 ^ 2; /* right in the lowest 5 bits, and in twice as many each time */
	for (i = 0; i < 4; i++)
		s.inv *= 2 - odd * s.inv;
	s.n = len / stride;
	return s;
}

static inline int pio_no_start(const struct pio_starts *s, uint64_t off)
{
	off *= s->inv;
	return (off >> s->shift | off << (-s->shift & 63)) >= s->n;
}

/* Where a ring begins and ends, and how many addresses did not fit. count.Index is the
 * same, and says who writes what. */
struct pio_index {
	uint32_t head;
	uint32_t tail;
	uint32_t lost;
};

/* pio_tx is one hardware transmit queue, and what the last pio_tx_send did. */
struct pio_tx {
	struct pio_frames f;
	uint64_t pool;       /* the rte_mempool the driver frees into */
	uint16_t port;
	uint16_t queue;

	uint32_t valid;      /* descriptors before the first bad one */
	uint32_t sent;       /* how many of those the driver says it took */
	uint32_t fault;      /* 0, or what the driver did wrong: PIO_TX_MIXED and so on */
	uint64_t bytes;      /* in the packets it took */

	/* The ring the driver frees into, as the addresses of its array and its
	 * pio_index, or zero; and for pio_tx_copy the mbufs of the queue's own frames, of which the
	 * first is at own. */
	uint64_t returned;
	uint64_t index;
	uint64_t own;
	struct pio_starts starts; /* of the mbufs from own on */
	uint32_t mask;

	uint32_t most;       /* packets the driver can be offered in one call */
};

/* What is in fault after the next three functions. They have then counted nothing of
 * the batch, and none of its frames may be used again. count.Fault has the same
 * numbers. */
#define PIO_TX_MIXED    1 /* the packets it took are not the first ones */
#define PIO_TX_FREED    2 /* it has freed the first one that it did not take */
#define PIO_TX_TOO_MANY 3 /* it says it took more than it was offered; sent is without that call */
#define PIO_TX_EXCESS   4 /* it has freed more than it had */

/* pio_tx_send checks each descriptor, writes its mbuf, and offers all of them to
 * the driver in one burst. It stops at the first descriptor that does not name
 * a packet inside one buffer, and offers those before it. It looks at no more
 * than UINT16_MAX, which no queue is deep enough to reach. mbufs is scratch for
 * n addresses, and out how many mbufs the driver has or has freed. Neither array is kept. */
void pio_tx_send(struct pio_tx *t, const struct pio_desc *descs, uint32_t n,
		 uint64_t *mbufs, uint32_t out);

/* pio_tx_count is count.Tx, field for field. */
struct pio_tx_count {
	uint64_t packets, bytes, batches, completed;
	int64_t in_flight;
};

/* pio_tx_frames sends n packets that are in the queue's own frames, given where
 * in the region each starts: it writes the mbufs, for packets of so many bytes
 * after the headroom, and offers them to the driver in one burst. It counts the
 * batch. mbufs is scratch for n addresses. Returns how many the driver took. */
uint32_t pio_tx_frames(struct pio_tx *t, const uint64_t *frames, const uint32_t *lens,
		       uint64_t *mbufs, uint32_t n, struct pio_tx_count *c);

/* pio_tx_copy is pio_tx_frames for packets that are in mem: it copies each entry's packet
 * into a frame, and stops at the first entry that is not a whole packet inside mem that
 * fits a frame. t->valid is how many there are before that.
 *
 * For the first reuse packets it takes the frames that the driver has freed out of the
 * ring, the oldest first. All that are in there must have been sent by this function or
 * pio_tx_frames. If one of those frames is not the queue's own, nothing is done and
 * t->valid is UINT32_MAX. For the others the frames are given. All n mbufs are in mbufs
 * afterwards, for the caller to put away those that were not sent. */
uint32_t pio_tx_copy(struct pio_tx *t, const uint8_t *mem, uint64_t mem_len,
		     const struct pio_desc *from, uint32_t reuse, const uint64_t *frames,
		     uint32_t n, uint64_t *mbufs, struct pio_tx_count *c);

/* pio_rx is one hardware receive queue, and what the last pio_rx_recv did. f covers the
 * queue's own frames and no others, which start first bytes into the memory that
 * descriptors count from. */
struct pio_rx {
	struct pio_frames f;
	uint64_t first;
	uint16_t port;
	uint16_t queue;

	uint32_t n;          /* descriptors written */
	uint32_t refused;    /* mbufs left in the scratch array for Go */
	uint32_t too_many;   /* the driver says it gave more than it was asked for */
	uint64_t bytes;      /* in the packets described */
};

/* The bits of pio_desc.options pio_rx_recv sets, and the one pio_tx_copy refuses. */
#define PIO_OPT_CONTINUED      (1u << 0)
#define PIO_OPT_CHECKSUM_OK    (1u << 1)
#define PIO_OPT_L3_CHECKSUM_OK (1u << 2)

/* pio_rx_recv takes one burst of up to max packets and writes a descriptor for
 * each. A packet that must be refused, or that is not in the mbuf of one of the
 * queue's own frames, is not touched: its mbuf's address goes to the front of mbufs, which is scratch
 * for max addresses. Neither array is kept. */
void pio_rx_recv(struct pio_rx *r, struct pio_desc *out, uint32_t max,
		 uint64_t *mbufs);

/* pio_rx_into is a hardware receive queue whose packets are copied out, and what
 * the last pio_rx_copy did. f covers the queue's own frames and no others. */
struct pio_rx_into {
	struct pio_frames f;
	struct pio_starts starts; /* of the frames in f */
	uint64_t supply;     /* the ring the driver takes buffers from: the address */
	uint64_t index;      /* of its array and of its pio_index */
	uint64_t returned;   /* the pio_index of the ring it frees into */
	uint32_t mask;
	uint16_t port;
	uint16_t queue;

	uint32_t bad;        /* an entry was no good, and nothing was done */
	uint32_t got;        /* mbufs the driver gave, all in the scratch array */
	uint32_t seen;       /* how many of them were dealt with; the rest is for Go */
	uint32_t n;          /* packets copied */
	uint32_t too_long;   /* packets dropped */
	uint32_t excess;     /* the driver gave more buffers than it had; nothing else was done */
	uint32_t too_many;   /* it says it gave more than it was asked for; the same */
	uint64_t bytes;      /* in the packets, dropped ones too */
};

/* pio_rx_copy receives into the caller's memory: it checks all entries, takes up
 * to max packets, at most one for each, copies them, and puts their buffers back
 * at the end of the supply. It stops at the first packet that is anything but a
 * good one in a buffer of this queue's own. Then it puts none back: seen says how many it
 * has copied, and the caller deals with all buffers. mbufs is scratch for max addresses.
 * No pointer is kept.
 *
 * out is how many buffers are with the driver, in the supply or in the returned ring. If
 * the driver gave more than it can have had of those, nothing is copied or put back: one of
 * them is somebody else's, and it is not known which. */
void pio_rx_copy(struct pio_rx_into *r, uint8_t *mem, uint64_t mem_len,
		 struct pio_desc *into, uint64_t entries, uint32_t max, uint32_t out,
		 uint64_t *mbufs);

/* The start of the frame that off is in, as pool.Spacing works it out. With a
 * reciprocal of zero it is a mask. */
static inline uint64_t pio_frame_of(uint64_t off, uint64_t stride, uint64_t inv)
{
	if (inv == 0)
		return off & ~(stride - 1);
	return (uint64_t)(((unsigned __int128)off * inv) >> 64) * stride;
}

/* pio_no_start, for tests. */
int pio_no_start_at(uint64_t stride, uint64_t len, uint64_t off);

/* The first of frames frames whose start pio_frame_of gets wrong, for an offset
 * at its start, middle or last byte, or frames if there is none. For tests. */
uint64_t pio_frame_of_differs(uint64_t stride, uint64_t inv, uint64_t frames);

#endif /* PACKETIO_DPDK_BURST_H */
