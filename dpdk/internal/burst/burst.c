//go:build linux && cgo && dpdk && (amd64 || arm64)

#include "burst.h"

/* What DPDK's own headers need to compile; see eal/shim.c. Nothing in this file
 * uses more than the baseline instruction set itself. */
#ifdef __x86_64__
#pragma GCC target("ssse3,sse4.2,rtm")
#endif

#include <rte_config.h>
#include <rte_ethdev.h>
#include <rte_mbuf.h>

#include <string.h>

/* How far ahead mbufs are fetched. They were last written when the driver
 * freed them, a ring ago. */
#define PIO_TX_AHEAD 4

void pio_tx_send(struct pio_tx *t, const struct pio_desc *descs, uint32_t n,
		 uint64_t *mbufs)
{
	const uint64_t stride = t->f.stride, inv = t->f.inv;
	const uint64_t region_len = t->f.region_len;
	const uint64_t mbuf0 = t->f.region + t->f.mbuf_off;
	const uint64_t buf_off = t->f.buf_off, buf_len = t->f.buf_len;
	struct rte_mempool *pool = (struct rte_mempool *)(uintptr_t)t->pool;
	/* data_off zero, one reference, one segment, no port. */
	uint64_t rearm0, bytes = 0;
	uint32_t i, sent;

	{
		const uint16_t word[4] = { 0, 1, 1, RTE_MBUF_PORT_INVALID };

		memcpy(&rearm0, word, sizeof(rearm0));
	}
	if (n > UINT16_MAX)
		n = UINT16_MAX; /* all that rte_eth_tx_burst can count */

	for (i = 0; i < n; i++) {
		uint64_t addr = descs[i].addr;
		uint64_t frame = pio_frame_of(addr, stride, inv);
		uint64_t within = addr - frame - buf_off;
		uint32_t len = descs[i].len;
		struct rte_mbuf *m;
		uint64_t rearm;

		if (i + PIO_TX_AHEAD < n) {
			/* A hint, so it does not matter that this descriptor
			 * has not been checked yet. */
			const char *next = (const char *)(uintptr_t)
				(mbuf0 + pio_frame_of(descs[i + PIO_TX_AHEAD].addr, stride, inv));

			__builtin_prefetch(next, 1);
			__builtin_prefetch(next + offsetof(struct rte_mbuf, next), 1);
		}

		/* The check queue.go's descOK makes, and in the same way: it
		 * subtracts, because a length may have come from the hardware.
		 * An address below the buffer wraps, and so does a length of
		 * zero, and both are refused as too large. */
		if (unlikely(addr >= region_len || within >= buf_len ||
			     (uint64_t)len - 1 >= buf_len - within))
			break;

		/* The same stores as mbuf.PrepareTx. The first is one word
		 * because drivers read it back as one. */
		m = (struct rte_mbuf *)(uintptr_t)(mbuf0 + frame);
		rearm = rearm0;
		{
			uint16_t data_off = (uint16_t)within;

			memcpy(&rearm, &data_off, sizeof(data_off));
		}
		memcpy(&m->rearm_data, &rearm, sizeof(rearm));
		m->ol_flags = 0;
		m->pkt_len = len;
		m->data_len = (uint16_t)len;
		m->next = NULL;
		m->pool = pool;

		mbufs[i] = (uint64_t)(uintptr_t)m;
		bytes += len;
	}

	t->valid = i;
	sent = 0;
	if (i > 0)
		sent = rte_eth_tx_burst(t->port, t->queue, (struct rte_mbuf **)mbufs, i);
	if (unlikely(sent > i))
		sent = 0; /* a driver that lies gets nothing recorded */
	t->sent = sent;
	while (i > sent)
		bytes -= descs[--i].len;
	t->bytes = bytes;
}

/* One writer, so a load and a store will do; relaxed atomics, so that a reader
 * on another processor never sees half of one. */
static inline void pio_count(uint64_t *p, uint64_t n)
{
	__atomic_store_n(p, __atomic_load_n(p, __ATOMIC_RELAXED) + n, __ATOMIC_RELAXED);
}

uint32_t pio_tx_frames(const struct pio_tx *t, const uint64_t *frames, const uint32_t *lens,
		       uint64_t *mbufs, uint32_t n, struct pio_tx_count *c)
{
	const uint64_t mbuf0 = t->f.region + t->f.mbuf_off;
	struct rte_mempool *pool = (struct rte_mempool *)(uintptr_t)t->pool;
	const uint16_t word[4] = { RTE_PKTMBUF_HEADROOM, 1, 1, RTE_MBUF_PORT_INVALID };
	uint64_t rearm, bytes = 0;
	uint32_t i, sent;

	memcpy(&rearm, word, sizeof(rearm));
	for (i = 0; i < n; i++) {
		struct rte_mbuf *m = (struct rte_mbuf *)(uintptr_t)(mbuf0 + frames[i]);
		uint32_t len = lens[i];

		if (i + PIO_TX_AHEAD < n) {
			const char *next = (const char *)(uintptr_t)
				(mbuf0 + frames[i + PIO_TX_AHEAD]);

			__builtin_prefetch(next, 1);
			__builtin_prefetch(next + offsetof(struct rte_mbuf, next), 1);
		}
		/* The same stores as mbuf.PrepareTx. */
		memcpy(&m->rearm_data, &rearm, sizeof(rearm));
		m->ol_flags = 0;
		m->pkt_len = len;
		m->data_len = (uint16_t)len;
		m->next = NULL;
		m->pool = pool;
		mbufs[i] = (uint64_t)(uintptr_t)m;
		bytes += len;
	}

	sent = rte_eth_tx_burst(t->port, t->queue, (struct rte_mbuf **)mbufs, n);
	if (unlikely(sent > n))
		sent = 0; /* a driver that lies gets nothing recorded */
	while (n > sent)
		bytes -= lens[--n];

	pio_count(&c->packets, sent);
	pio_count(&c->bytes, bytes);
	pio_count(&c->batches, sent > 0);
	pio_count((uint64_t *)&c->in_flight, (uint64_t)sent);
	return sent;
}

/* How far ahead a received mbuf is fetched. The driver has just written most of
 * them, so this matters only where it has not. */
#define PIO_RX_AHEAD 4

void pio_rx_recv(struct pio_rx *r, struct pio_desc *out, uint32_t max,
		 uint64_t *mbufs)
{
	const uint64_t stride = r->f.stride, inv = r->f.inv;
	const uint64_t region = r->f.region, region_len = r->f.region_len;
	const uint64_t mbuf0 = region + r->f.mbuf_off;
	const uint64_t buf_off = r->f.buf_off, buf_len = r->f.buf_len;
	struct pio_desc *d = out;
	uint32_t i, got, refused = 0;
	uint64_t bytes = 0;

	if (max > UINT16_MAX)
		max = UINT16_MAX;
	got = rte_eth_rx_burst(r->port, r->queue, (struct rte_mbuf **)mbufs, max);
	if (unlikely(got > max))
		got = 0; /* a driver that lies gets nothing recorded */

	for (i = 0; i < got; i++) {
		uint64_t off = mbufs[i] - region, frame, addr, within, flags;
		const struct rte_mbuf *m;
		uint32_t len;

		if (i + PIO_RX_AHEAD < got)
			__builtin_prefetch((const void *)(uintptr_t)mbufs[i + PIO_RX_AHEAD]);

		if (unlikely(off >= region_len)) { /* below the region it wraps */
			mbufs[refused++] = mbufs[i];
			continue;
		}
		frame = pio_frame_of(off, stride, inv);
		m = (const struct rte_mbuf *)(uintptr_t)(mbuf0 + frame);
		within = m->data_off;
		addr = frame + buf_off + within;
		len = m->data_len;
		/* What queue.go's describe refuses, by the same arithmetic. */
		if (unlikely(m->nb_segs != 1 || within >= buf_len ||
			     (uint64_t)len - 1 >= buf_len - within)) {
			mbufs[refused++] = mbufs[i];
			continue;
		}
		flags = m->ol_flags;
		d->addr = addr;
		d->len = len;
		d->options = 0;
		if ((flags & RTE_MBUF_F_RX_IP_CKSUM_MASK) == RTE_MBUF_F_RX_IP_CKSUM_GOOD) {
			d->options = PIO_OPT_L3_CHECKSUM_OK;
			if ((flags & RTE_MBUF_F_RX_L4_CKSUM_MASK) == RTE_MBUF_F_RX_L4_CKSUM_GOOD)
				d->options |= PIO_OPT_CHECKSUM_OK;
		}
		/* The caller reads the headers next. */
		__builtin_prefetch((const void *)(uintptr_t)(region + addr));
		bytes += len;
		d++;
	}
	r->n = d - out;
	r->refused = refused;
	r->bytes = bytes;
}

uint64_t pio_frame_of_differs(uint64_t stride, uint64_t inv, uint64_t frames)
{
	uint64_t f, start;

	for (f = 0, start = 0; f < frames; f++, start += stride)
		if (pio_frame_of(start, stride, inv) != start ||
		    pio_frame_of(start + stride / 2, stride, inv) != start ||
		    pio_frame_of(start + stride - 1, stride, inv) != start)
			return f;
	return frames;
}
