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

#ifdef __x86_64__
#include <emmintrin.h>
#endif

static inline struct pio_index *pio_at(uint64_t index)
{
	return (struct pio_index *)(uintptr_t)index;
}

/* Whether the driver has freed something that did not fit. Read it after the tail. */
static inline int pio_overflowed(const struct pio_index *at)
{
	return __atomic_load_n(&at->lost, __ATOMIC_RELAXED) != 0;
}

static inline uint32_t pio_tx_tail(const struct pio_tx *t)
{
	return t->returned ? __atomic_load_n(&pio_at(t->index)->tail, __ATOMIC_ACQUIRE) : 0;
}

/* When a driver takes only some packets, the callers go on with those after the count it
 * returned: they have the frames again. It has to mean the first ones by that, and to
 * leave the others alone. Two drivers do not.
 *
 * Bonding deals a batch out to its members and moves the packets that one of them refused
 * to the end. The array then has other mbufs from the count on than were put there.
 *
 * netvsc copies a small packet and frees its mbuf, and may find only then that the channel
 * is full. The first packet that it refused is then one that it has freed.
 *
 * Opening a device keeps both from happening. If one does all the same, it is not known
 * whose the frames are, so the queue ends: PIO_TX_MIXED and PIO_TX_FREED. The same goes
 * for a driver that says it took more than it was offered, PIO_TX_TOO_MANY, or that has
 * freed more than it had, PIO_TX_EXCESS. Go counts such a batch: see broken in queue.go. */

/* Whether the driver has freed mbuf since the returned ring's tail was at before. */
static int pio_tx_freed(const struct pio_tx *t, uint64_t mbuf, uint32_t before)
{
	const uint64_t *buf = (const uint64_t *)(uintptr_t)t->returned;
	uint32_t i;

	for (i = pio_tx_tail(t); i != before; i--)
		if (buf[(i - 1) & t->mask] == mbuf)
			return 1;
	return 0;
}

/* Whether more mbufs wait in the returned ring than can, or did not even fit: out were with
 * the driver or in there before the burst, without those taken out of it since, and it took
 * sent. */
static inline int pio_tx_excess(const struct pio_tx *t, uint32_t out, uint32_t sent)
{
	const struct pio_index *at = pio_at(t->index);

	return t->returned && (pio_tx_tail(t) - at->head > out + sent || pio_overflowed(at));
}

/* pio_tx_offer has the driver take the first of n packets, and says how many it took. Not
 * all drivers can be offered any number in one call: see most. Between two calls it looks at
 * the returned ring: what the driver takes next could make a wrong number a possible one again.
 * out is as for pio_tx_excess. Tx.offer in queue.go is the same. */
static inline uint32_t pio_tx_offer(struct pio_tx *t, uint64_t *mbufs, uint32_t n, uint32_t out)
{
	uint32_t sent = 0, want, k;

	t->fault = 0;
	for (;;) {
		want = RTE_MIN(n - sent, t->most);
		k = rte_eth_tx_burst(t->port, t->queue, (struct rte_mbuf **)mbufs + sent, want);
		if (unlikely(k > want)) {
			t->fault = PIO_TX_TOO_MANY;
			break;
		}
		sent += k;
		if (likely(k < want || sent == n))
			break;
		if (unlikely(pio_tx_excess(t, out, sent))) {
			t->fault = PIO_TX_EXCESS;
			break;
		}
	}
	return sent;
}

/* In how many calls the driver took sent packets: all but the last of them whole. */
static inline uint32_t pio_tx_calls(const struct pio_tx *t, uint32_t sent)
{
	return likely(sent <= t->most) ? sent > 0 : (sent - 1) / t->most + 1;
}

/* How far ahead mbufs are fetched. They were last written when the driver
 * freed them, a ring ago. */
#define PIO_TX_AHEAD 4

void pio_tx_send(struct pio_tx *t, const struct pio_desc *descs, uint32_t n,
		 uint64_t *mbufs, uint32_t out)
{
	const uint64_t stride = t->f.stride, inv = t->f.inv;
	const uint64_t region_len = t->f.region_len;
	const uint64_t mbuf0 = t->f.region + t->f.mbuf_off;
	const uint64_t buf_off = t->f.buf_off, buf_len = t->f.buf_len;
	struct rte_mempool *pool = (struct rte_mempool *)(uintptr_t)t->pool;
	/* data_off zero, one reference, one segment, no port. */
	uint64_t rearm0, bytes = 0;
	uint32_t i, k, sent, before;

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
			uint64_t next = mbuf0 +
				pio_frame_of(descs[i + PIO_TX_AHEAD].addr, stride, inv);

			__builtin_prefetch((const void *)(uintptr_t)next, 1);
			__builtin_prefetch((const void *)(uintptr_t)
					   (next + offsetof(struct rte_mbuf, next)), 1);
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
	sent = t->fault = 0;
	before = pio_tx_tail(t);
	if (i > 0)
		sent = pio_tx_offer(t, mbufs, i, out);
	t->sent = sent;
	if (sent < i && likely(!t->fault)) {
		if (unlikely(pio_tx_excess(t, out, sent)))
			t->fault = PIO_TX_EXCESS;
		else if (unlikely(pio_tx_freed(t, mbufs[sent], before)))
			t->fault = PIO_TX_FREED;
		for (k = sent; k < i; k++)
			if (unlikely(mbufs[k] != mbuf0 + pio_frame_of(descs[k].addr, stride, inv)))
				t->fault = PIO_TX_MIXED;
	}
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

/* How many mbufs the driver has or has freed, as far as they are counted. */
static inline uint32_t pio_out(const struct pio_tx_count *c)
{
	return (uint32_t)__atomic_load_n(&c->in_flight, __ATOMIC_RELAXED);
}

uint32_t pio_tx_frames(struct pio_tx *t, const uint64_t *frames, const uint32_t *lens,
		       uint64_t *mbufs, uint32_t n, struct pio_tx_count *c)
{
	const uint64_t mbuf0 = t->f.region + t->f.mbuf_off;
	struct rte_mempool *pool = (struct rte_mempool *)(uintptr_t)t->pool;
	const uint16_t word[4] = { RTE_PKTMBUF_HEADROOM, 1, 1, RTE_MBUF_PORT_INVALID };
	uint64_t rearm, bytes = 0;
	uint32_t i, sent, before;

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

	before = pio_tx_tail(t);
	sent = pio_tx_offer(t, mbufs, n, pio_out(c));
	if (sent < n) {
		if (likely(!t->fault)) {
			if (unlikely(pio_tx_excess(t, pio_out(c), sent)))
				t->fault = PIO_TX_EXCESS;
			else if (unlikely(pio_tx_freed(t, mbufs[sent], before)))
				t->fault = PIO_TX_FREED;
			for (i = sent; i < n; i++)
				if (unlikely(mbufs[i] != mbuf0 + frames[i]))
					t->fault = PIO_TX_MIXED;
		}
		if (unlikely(t->fault))
			return sent;
	}
	while (n > sent)
		bytes -= lens[--n];

	pio_count(&c->packets, sent);
	pio_count(&c->bytes, bytes);
	pio_count(&c->batches, pio_tx_calls(t, sent));
	pio_count((uint64_t *)&c->in_flight, (uint64_t)sent);
	return sent;
}

/* What the NIC says about a received packet's checksums, as packetio's options. */
static inline uint32_t pio_checksums(uint64_t flags)
{
	if ((flags & RTE_MBUF_F_RX_IP_CKSUM_MASK) != RTE_MBUF_F_RX_IP_CKSUM_GOOD)
		return 0;
	if ((flags & RTE_MBUF_F_RX_L4_CKSUM_MASK) != RTE_MBUF_F_RX_L4_CKSUM_GOOD)
		return PIO_OPT_L3_CHECKSUM_OK;
	return PIO_OPT_L3_CHECKSUM_OK | PIO_OPT_CHECKSUM_OK;
}

/* Set in an mbuf whose packet is not in the buffer behind it, but in other memory that
 * the driver attached. mbuf.Elsewhere is the same in Go. */
#define PIO_ELSEWHERE (RTE_MBUF_F_EXTERNAL | RTE_MBUF_F_INDIRECT)

/* Whether a buffer that says it is a whole packet has another one behind it. DPDK does not
 * allow that, and the second one is lost. But next is in the mbuf's second cache line, and
 * nothing else here needs that: reading it cost 2 to 5 cycles a packet on an X550. So only
 * the checked build looks, here and in describe in queue.go. */
static inline int pio_linked(const struct rte_mbuf *m)
{
#ifdef PIO_CHECKED
	return m->next != NULL;
#else
	(void)m;
	return 0;
#endif
}

/* How far ahead a received mbuf is fetched. The driver has just written most of
 * them, so this matters only where it has not. */
#define PIO_RX_AHEAD 4

void pio_rx_recv(struct pio_rx *r, struct pio_desc *out, uint32_t max,
		 uint64_t *mbufs)
{
	const uint64_t stride = r->f.stride, inv = r->f.inv;
	const uint64_t region = r->f.region, region_len = r->f.region_len;
	const uint64_t mbuf_off = r->f.mbuf_off, buf_len = r->f.buf_len;
	const uint64_t data = r->first + r->f.buf_off; /* of the first frame */
	struct pio_desc *d = out;
	uint32_t i, got, refused = 0;
	uint64_t bytes = 0;

	if (max > UINT16_MAX)
		max = UINT16_MAX;
	got = rte_eth_rx_burst(r->port, r->queue, (struct rte_mbuf **)mbufs, max);
	r->too_many = got > max;
	if (unlikely(got > max))
		got = 0; /* nothing in mbufs can be trusted */

	for (i = 0; i < got; i++) {
		uint64_t off = mbufs[i] - region, frame = pio_frame_of(off, stride, inv);
		const struct rte_mbuf *m = (const struct rte_mbuf *)(uintptr_t)mbufs[i];
		uint64_t addr, within, flags;
		uint32_t len;

		if (i + PIO_RX_AHEAD < got)
			__builtin_prefetch((const void *)(uintptr_t)mbufs[i + PIO_RX_AHEAD]);

		/* The mbuf of one of this queue's frames and nothing else. Rounding
		 * another address down would give that frame a second owner. */
		if (unlikely(off >= region_len || off != frame + mbuf_off)) {
			mbufs[refused++] = mbufs[i];
			continue;
		}
		within = m->data_off;
		addr = data + frame + within;
		len = m->data_len;
		flags = m->ol_flags;
		/* What queue.go's describe refuses, by the same arithmetic. */
		if (unlikely(m->nb_segs != 1 || pio_linked(m) ||
			     (flags & PIO_ELSEWHERE) || m->buf_addr != m + 1 || within >= buf_len ||
			     (uint64_t)len - 1 >= buf_len - within)) {
			mbufs[refused++] = mbufs[i];
			continue;
		}
		d->addr = addr;
		d->len = len;
		d->options = pio_checksums(flags);
		/* The caller reads the headers next. */
		__builtin_prefetch((const char *)(m + 1) + within);
		bytes += len;
		d++;
	}
	r->n = d - out;
	r->refused = refused;
	r->bytes = bytes;
}

/* The most that is asked of the driver at once. Vector receive functions give no
 * more than this. */
#define PIO_DRIVER_BURST 32

/* The least. Some of them receive in groups of 4 or 8 and give nothing for less. */
#define PIO_SMALLEST_BURST 8

/* Reads and writes exactly len bytes. Between 32 and 128 the moves overlap in the
 * middle, which is cheaper than finding out how many are needed. */
static inline void pio_copy(uint8_t *to, const uint8_t *from, uint32_t len)
{
#ifdef __x86_64__
#define PIO_MOVE16(at) _mm_storeu_si128((__m128i *)(to + (at)), \
					_mm_loadu_si128((const __m128i *)(from + (at))))
	if (likely(len >= 32 && len <= 128)) {
		if (len > 64) {
			PIO_MOVE16(32);
			PIO_MOVE16(48);
			PIO_MOVE16(len - 64);
			PIO_MOVE16(len - 48);
		}
		PIO_MOVE16(0);
		PIO_MOVE16(16);
		PIO_MOVE16(len - 32);
		PIO_MOVE16(len - 16);
		return;
	}
#endif
	memcpy(to, from, len);
}

/* How many buffers the driver can have, of out that it, the supply and the returned ring
 * have between them, and no more than the supply has room for. The returned ring is read
 * first: a buffer that moves on meanwhile is then missing from both, and the number too
 * large and never too small. After an overflow nothing is certain, and it is zero. Rx.enough
 * in queue.go is the same. */
static inline uint32_t pio_rx_budget(const struct pio_rx_into *r, uint32_t out)
{
	const struct pio_index *ret = pio_at(r->returned), *sup = pio_at(r->index);
	const uint32_t back = __atomic_load_n(&ret->tail, __ATOMIC_ACQUIRE) - ret->head;
	const int overflowed = pio_overflowed(ret);
	const uint32_t used = sup->tail - __atomic_load_n(&sup->head, __ATOMIC_ACQUIRE);
	const uint32_t most = RTE_MIN(r->mask + 1, out > back ? out - back : 0);

	return !overflowed && most > used ? most - used : 0;
}

/* Puts n buffers at the end of the supply, which has room for them: see pio_rx_budget. The
 * driver may take from the other end on another thread, as virtio-user does when
 * it reconnects, so the addresses have to be there before the index says so. */
static inline void pio_supply_put(struct pio_rx_into *r, const uint64_t *mbufs, uint32_t n)
{
	uint64_t *buf = (uint64_t *)(uintptr_t)r->supply;
	uint32_t *tail = &pio_at(r->index)->tail;
	const uint32_t end = *tail, at = end & r->mask, first = RTE_MIN(n, r->mask + 1 - at);

	memcpy(buf + at, mbufs, first * sizeof(*buf));
	memcpy(buf, mbufs + first, (n - first) * sizeof(*buf));
	__atomic_store_n(tail, end + n, __ATOMIC_RELEASE);
}

/* How many of n mbufs are those of the queue's own frames. */
static uint32_t pio_rx_own(const struct pio_rx_into *r, const uint64_t *mbufs, uint32_t n)
{
	uint32_t i, own = 0;

	for (i = 0; i < n; i++) {
		uint64_t off = mbufs[i] - r->f.region;

		own += off < r->f.region_len &&
		       off == pio_frame_of(off, r->f.stride, r->f.inv) + r->f.mbuf_off;
	}
	return own;
}

/* Whether any entry has no room or is not inside size bytes of memory. The differences
 * below go under zero for a bad entry, and that sets the top bit. So they can be joined
 * with | and tested once for the whole batch, without a branch for each entry. An address
 * with the top bit set is bad too; without that, two wraps could make a small number. */
static inline uint64_t pio_entries_bad(const struct pio_desc *d, uint64_t n, uint64_t size)
{
	uint64_t bad = 0, i;

	for (i = 0; i < n; i++) {
		uint64_t left = size - d[i].addr;

		bad |= d[i].addr | left | (left - d[i].len) | ((uint64_t)d[i].len - 1);
	}
	return bad >> 63;
}

/* Copies packets from entries i to n into the frames of the mbufs with the same number,
 * writes those mbufs, and adds the lengths to bytes. It returns where it stopped: at n, or
 * at the first bad entry. reused says that the mbufs have just come back from the driver. */
static inline uint32_t pio_copy_frames(const struct pio_tx *t, const uint8_t *mem, uint64_t mem_len,
				       const struct pio_desc *from, const uint64_t *mbufs,
				       uint32_t i, uint32_t n, int reused, uint64_t *bytes)
{
	const uint64_t room = t->f.buf_len - RTE_PKTMBUF_HEADROOM;
	struct rte_mempool *pool = (struct rte_mempool *)(uintptr_t)t->pool;
	const uint16_t word[4] = { RTE_PKTMBUF_HEADROOM, 1, 1, RTE_MBUF_PORT_INVALID };
	uint64_t rearm;

	memcpy(&rearm, word, sizeof(rearm));
	for (; i < n; i++) {
		struct rte_mbuf *m = (struct rte_mbuf *)(uintptr_t)mbufs[i];
		const uint64_t addr = from[i].addr, len = from[i].len, left = mem_len - addr;

		if (i + PIO_TX_AHEAD < n) {
			const char *next = (const char *)(uintptr_t)mbufs[i + PIO_TX_AHEAD];

			__builtin_prefetch(next, 1);
			if (!reused)
				__builtin_prefetch(next + offsetof(struct rte_mbuf, next), 1);
			__builtin_prefetch(next + sizeof(*m) + RTE_PKTMBUF_HEADROOM, 1);
		}
		/* As in pio_entries_bad, and no longer than a frame, and whole. */
		if (unlikely((addr | left | (left - len) | (len - 1) | (room - len)) >> 63 ||
			     from[i].options & PIO_OPT_CONTINUED))
			break;
		pio_copy((uint8_t *)(m + 1) + RTE_PKTMBUF_HEADROOM, mem + addr, len);
		/* The same stores as mbuf.PrepareTx. */
		memcpy(&m->rearm_data, &rearm, sizeof(rearm));
		m->ol_flags = 0;
		m->pkt_len = len;
		m->data_len = (uint16_t)len;
		/* A driver frees an mbuf with no next one, and into the pool it names,
		 * so one that has just come back here has both already. */
		if (!reused) {
			m->next = NULL;
			m->pool = pool;
		}
		*bytes += len;
	}
	return i;
}

/* Takes the n oldest mbufs out of the returned ring, or none and returns false if they
 * are not there or not all of this queue's own frames. The driver may add to the other
 * end on another thread, as virtio-user does when it reconnects. */
static inline int pio_returned_take(const struct pio_tx *t, uint64_t *mbufs, uint32_t n)
{
	const uint64_t *buf = (const uint64_t *)(uintptr_t)t->returned;
	uint32_t *head = &pio_at(t->index)->head;
	const uint32_t start = *head, at = start & t->mask, first = RTE_MIN(n, t->mask + 1 - at);
	const uint64_t own = t->own, own_len = t->own_len, stride = t->f.stride, inv = t->f.inv;
	uint64_t bad = 0;
	uint32_t i;

	if (pio_tx_tail(t) - start < n || unlikely(pio_overflowed(pio_at(t->index))))
		return 0;
	memcpy(mbufs, buf + at, first * sizeof(*buf));
	memcpy(mbufs + first, buf, (n - first) * sizeof(*buf));
	/* The check pool.PushAll makes: exactly an mbuf, however far apart they are. */
	for (i = 0; i < n; i++) {
		uint64_t off = mbufs[i] - own;

		bad |= (off >= own_len) | (off ^ pio_frame_of(off, stride, inv));
	}
	if (unlikely(bad))
		return 0;
	__atomic_store_n(head, start + n, __ATOMIC_RELEASE);
	return 1;
}

uint32_t pio_tx_copy(struct pio_tx *t, const uint8_t *mem, uint64_t mem_len,
		     const struct pio_desc *from, uint32_t reuse, const uint64_t *frames, uint32_t n,
		     uint64_t *mbufs, struct pio_tx_count *c)
{
	const uint64_t mbuf0 = t->f.region + t->f.mbuf_off;
	const uint64_t *ring = (const uint64_t *)(uintptr_t)t->returned;
	const uint32_t start = reuse > 0 ? pio_at(t->index)->head : 0;
	uint64_t bytes = 0;
	uint32_t i, k, before, sent = 0;
	int excess;

	t->fault = 0;
	if (reuse > 0 && !pio_returned_take(t, mbufs, reuse)) {
		t->valid = UINT32_MAX;
		return 0;
	}
	for (i = reuse; i < n; i++)
		mbufs[i] = mbuf0 + frames[i - reuse];
	i = pio_copy_frames(t, mem, mem_len, from, mbufs, 0, reuse, 1, &bytes);
	if (i == reuse)
		i = pio_copy_frames(t, mem, mem_len, from, mbufs, i, n, 0, &bytes);
	t->valid = i;
	before = pio_tx_tail(t);
	if (i > 0)
		sent = pio_tx_offer(t, mbufs, i, pio_out(c) - reuse);
	if (sent < i) {
		if (likely(!t->fault)) {
			excess = pio_tx_excess(t, pio_out(c) - reuse, sent);
			if (unlikely(excess))
				t->fault = PIO_TX_EXCESS;
			else if (unlikely(pio_tx_freed(t, mbufs[sent], before)))
				t->fault = PIO_TX_FREED;
			/* What was taken from the ring is still there, unless the driver has
			 * freed too many: from start on it has had room for all that is out,
			 * and for the packets that this burst took. */
			for (k = sent; k < i && likely(!excess); k++)
				if (unlikely(mbufs[k] != (k < reuse ? ring[(start + k) & t->mask] :
							  mbuf0 + frames[k - reuse])))
					t->fault = PIO_TX_MIXED;
		}
		if (unlikely(t->fault))
			return sent;
	}
	while (i > sent) /* from the caller's entries: the mbufs are not read again */
		bytes -= from[--i].len;

	pio_count(&c->packets, sent);
	pio_count(&c->bytes, bytes);
	pio_count(&c->batches, pio_tx_calls(t, sent));
	pio_count(&c->completed, reuse);
	pio_count((uint64_t *)&c->in_flight, (uint64_t)sent - reuse);
	return sent;
}

void pio_rx_copy(struct pio_rx_into *r, uint8_t *mem, uint64_t mem_len,
		 struct pio_desc *into, uint64_t entries, uint32_t max, uint32_t out,
		 uint64_t *mbufs)
{
	const uint64_t stride = r->f.stride, inv = r->f.inv;
	const uint64_t region = r->f.region, region_len = r->f.region_len;
	const uint64_t mbuf_off = r->f.mbuf_off, buf_len = r->f.buf_len;
	struct pio_desc *d = into;
	uint32_t got = 0, too_long = 0, budget, i;
	uint64_t bytes = 0;

	r->bad = r->got = r->seen = r->n = r->too_long = r->excess = r->too_many = 0;
	r->bytes = 0;
	if (unlikely(pio_entries_bad(into, entries, mem_len))) {
		r->bad = 1;
		return;
	}
	while (got < max) {
		uint32_t want = RTE_MIN(max - got, (uint32_t)PIO_DRIVER_BURST);
		uint32_t k;

		if (unlikely(got > 0 && want < PIO_SMALLEST_BURST))
			break; /* the packets wait for the next call */
		k = rte_eth_rx_burst(r->port, r->queue, (struct rte_mbuf **)mbufs + got, want);
		if (unlikely(k > want)) {
			r->too_many = 1;
			return;
		}
		for (i = 0; i < k; i++)
			__builtin_prefetch((const void *)(uintptr_t)(mbufs[got + i] +
					   sizeof(struct rte_mbuf) + RTE_PKTMBUF_HEADROOM));
		got += k;
		if (k < want)
			break;
	}
	/* Before anything is made of it: with one buffer too many, one is somebody else's, and
	 * it could be any of them. For what is no buffer at all Go has a better error. */
	if (got > 0) {
		budget = pio_rx_budget(r, out);
		if (unlikely(got > budget && pio_rx_own(r, mbufs, got) > budget)) {
			r->excess = 1;
			return;
		}
	}
	for (i = 0; i < got; i++) {
		const struct rte_mbuf *m = (const struct rte_mbuf *)(uintptr_t)mbufs[i];
		uint64_t off = mbufs[i] - region, rearm, flags;
		uint32_t within, len;

		/* The mbuf of one of this queue's frames and nothing else, because the
		 * buffer goes back to the driver without anybody looking again. */
		if (unlikely(off >= region_len || off != pio_frame_of(off, stride, inv) + mbuf_off))
			break;
		memcpy(&rearm, &m->rearm_data, sizeof(rearm)); /* data_off, refcnt, nb_segs, port */
		within = (uint16_t)rearm;
		len = m->data_len;
		flags = m->ol_flags;
		/* What queue.go's describe refuses. */
		if (unlikely((uint16_t)(rearm >> 32) != 1 || pio_linked(m) ||
			     (flags & PIO_ELSEWHERE) || m->buf_addr != m + 1 || len == 0 || within + len > buf_len))
			break;
		bytes += len;
		if (unlikely(len > d->len)) {
			too_long++;
			continue;
		}
		pio_copy(mem + d->addr, (const uint8_t *)(m + 1) + within, len);
		d->len = len;
		d->options = pio_checksums(flags);
		d++;
	}
	if (likely(i == got) && got > 0)
		pio_supply_put(r, mbufs, got);
	r->got = got;
	r->seen = i;
	r->n = d - into;
	r->too_long = too_long;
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
