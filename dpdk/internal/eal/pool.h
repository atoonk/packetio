/* What the two kinds of mempool in shim.c and arena.c share. Only for C with DPDK's headers. */

#ifndef PACKETIO_DPDK_POOL_H
#define PACKETIO_DPDK_POOL_H

#include <string.h>

struct pio_arena;

/* What the mempool library puts in front of every object.
 *
 * NOT a fixed 64. The mempool aligns each object header up to
 * RTE_MEMPOOL_ALIGN, which is RTE_CACHE_LINE_SIZE -- 64 on x86-64 but *128 on
 * aarch64*, because Graviton has 128-byte cache lines. Hardcoding 64 makes
 * elt_size 64 bytes too large on arm64, the library pads the object out to the
 * next alignment boundary, and objects stop being exactly one frame apart.
 * Measured on a c8gn.large: header 128, trailer 64, and Open refused.
 *
 * It is still checked against the mempool actually built rather than trusted. */
#define PIO_OBJ_HEADER \
	((int)RTE_ALIGN_CEIL(sizeof(struct rte_mempool_objhdr), RTE_MEMPOOL_ALIGN))

/* pio_rx_reset puts an mbuf into the state the driver needs to receive into it:
 * mbuf.ResetRx, which says why it is these fields. It has to happen to every
 * buffer: the frame may have been sent on another queue, which left that
 * queue's pool in it, or have come out of a chain. */
static inline void pio_rx_reset(struct rte_mbuf *m, struct rte_mempool *mp)
{
	const uint16_t word[4] = { RTE_PKTMBUF_HEADROOM, 1, 1, RTE_MBUF_PORT_INVALID };

	memcpy(&m->rearm_data, word, sizeof(word));
	m->pool = mp;
	m->next = NULL;
}

/* Both kinds have the operations "packetio", and an arena's call these. DPDK has room for 16 sets of operations
 * and leaves out what comes later: Ubuntu's own are 15, so another set would cost some program one of those. */
int pio_arena_enqueue(struct rte_mempool *mp, void *const *obj, unsigned n);
int pio_arena_dequeue(struct rte_mempool *mp, void **obj, unsigned n);
uint32_t pio_arena_level(const struct pio_arena *a);

static inline int pio_is_arena(const struct rte_mempool *mp) { return unlikely(mp->pool_data != NULL); }

/* pio_mempool_build is a mempool populated over n frames at vaddr. config is an arena, or a struct pio_pool. */
int pio_mempool_build(const char *name, void *vaddr, uint64_t page_size, uint32_t n, uint32_t stride,
		      uint32_t room, int socket, int arena, void *config,
		      struct rte_mempool **mp_out, char *err, size_t errlen);

#endif
