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

/* pio_tx is one hardware transmit queue, and what the last pio_tx_send did. */
struct pio_tx {
	struct pio_frames f;
	uint64_t pool;       /* the rte_mempool the driver frees into */
	uint16_t port;
	uint16_t queue;

	uint32_t valid;      /* descriptors before the first bad one */
	uint32_t sent;       /* how many of those the driver took */
	uint64_t bytes;      /* in the packets it took */
};

/* pio_tx_send checks each descriptor, writes its mbuf, and offers all of them to
 * the driver in one burst. It stops at the first descriptor that does not name
 * a packet inside one buffer, and offers those before it. It looks at no more
 * than UINT16_MAX, which no queue is deep enough to reach. mbufs is scratch for
 * n addresses. Neither array is kept. */
void pio_tx_send(struct pio_tx *t, const struct pio_desc *descs, uint32_t n,
		 uint64_t *mbufs);

/* pio_tx_count is count.Tx, field for field. */
struct pio_tx_count {
	uint64_t packets, bytes, batches, completed;
	int64_t in_flight;
};

/* pio_tx_frames sends n packets that are in the queue's own frames, given where
 * in the region each starts: it writes the mbufs, for packets of so many bytes
 * after the headroom, and offers them to the driver in one burst. It counts the
 * batch. mbufs is scratch for n addresses. Returns how many the driver took. */
uint32_t pio_tx_frames(const struct pio_tx *t, const uint64_t *frames, const uint32_t *lens,
		       uint64_t *mbufs, uint32_t n, struct pio_tx_count *c);

/* pio_rx is one hardware receive queue, and what the last pio_rx_recv did. */
struct pio_rx {
	struct pio_frames f;
	uint16_t port;
	uint16_t queue;

	uint32_t n;          /* descriptors written */
	uint32_t refused;    /* mbufs left in the scratch array for Go */
	uint64_t bytes;      /* in the packets described */
};

/* The bits of pio_desc.options pio_rx_recv sets. */
#define PIO_OPT_CHECKSUM_OK    (1u << 1)
#define PIO_OPT_L3_CHECKSUM_OK (1u << 2)

/* pio_rx_recv takes one burst of up to max packets and writes a descriptor for
 * each. A packet that must be refused, or whose mbuf is not in the region, is
 * not touched: its mbuf's address goes to the front of mbufs, which is scratch
 * for max addresses. Neither array is kept. */
void pio_rx_recv(struct pio_rx *r, struct pio_desc *out, uint32_t max,
		 uint64_t *mbufs);

/* The start of the frame that off is in, as pool.Spacing works it out. With a
 * reciprocal of zero it is a mask. */
static inline uint64_t pio_frame_of(uint64_t off, uint64_t stride, uint64_t inv)
{
	if (inv == 0)
		return off & ~(stride - 1);
	return (uint64_t)(((unsigned __int128)off * inv) >> 64) * stride;
}

/* The first of frames frames whose start pio_frame_of gets wrong, for an offset
 * at its start, middle or last byte, or frames if there is none. For tests. */
uint64_t pio_frame_of_differs(uint64_t stride, uint64_t inv, uint64_t frames);

#endif /* PACKETIO_DPDK_BURST_H */
