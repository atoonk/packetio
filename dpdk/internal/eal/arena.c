#include "shim.h"
#include "arena.h"

#ifdef __x86_64__
#pragma GCC target("ssse3,sse4.2,rtm") /* see shim.c */
#endif

#include <rte_config.h>
#include <rte_ethdev.h>
#include <rte_mbuf.h>
#include <rte_mempool.h>
#include <rte_malloc.h>
#include <rte_vect.h>

#include <errno.h>
#include <stdlib.h>

#include "pool.h"

struct pio_arena {
	/* Any thread. */
	uint64_t fault; /* 0, or the first one for good */
	uint32_t held;

	/* Only the holder, but level is read by any thread. */
	uint32_t level __rte_cache_aligned; /* frames on the stack */
	uint32_t frames;
	uint32_t *stack;        /* numbers of frames */
	uint8_t *owner;         /* of each frame */
	struct pio_packet *packet; /* in each frame */
	uint64_t first, stride; /* where the first mbuf is, and from one to the next */
	uint64_t inv;           /* 2^64 / stride, rounded up */
	uint32_t buffer;        /* how long the buffer in a frame is, with the headroom */
	struct rte_mempool *mp;
	struct {
		uint32_t out, most, place;
		uint8_t used;
	} queue[256 + 1]; /* by its number as an owner. The last one is no queue: see pio_arena_enqueue */
	struct {
		uint16_t port;
		uint8_t used, rx; /* rx: the receive queue's number, or 0 */
	} at[PIO_ARENA_PORTS];
};

/* The arenas this thread holds. It is of the thread, so that a driver's call can tell whether it is the
 * holder's without looking at anything another thread writes. */
static __thread struct {
	uint32_t n, doing;
	uint16_t port;
	uint8_t lacked; /* in this receive the driver wanted more buffers than there were */
	uint32_t place[PIO_HOLD_MOST];
	struct pio_arena *a[PIO_HOLD_MOST];
} hold;

uint64_t pio_arena_fault(struct pio_arena *a) { return __atomic_load_n(&a->fault, __ATOMIC_ACQUIRE); }

uint32_t pio_arena_level(const struct pio_arena *a) { return __atomic_load_n(&a->level, __ATOMIC_RELAXED); }

/* Ends the arena, unless it has ended: then the fault it has stays. Returns the one it has. */
static uint64_t end_arena(struct pio_arena *a, uint32_t reason, uint32_t doing, uint16_t port, uint32_t frame)
{
	const uint64_t owner = frame < a->frames ? a->owner[frame] : 0;
	const uint64_t mine = (uint64_t)reason << 56 | (uint64_t)doing << 48 | (uint64_t)port << 32 | owner << 24 | frame;
	uint64_t first = 0;

	if (__atomic_compare_exchange_n(&a->fault, &first, mine, 0, __ATOMIC_ACQ_REL, __ATOMIC_ACQUIRE))
		return mine;
	return first;
}

uint64_t pio_arena_retire(struct pio_arena *a, uint16_t port)
{
	return end_arena(a, PIO_FAULT_RETIRED, 0, port, PIO_NO_FRAME);
}

/* ---------------------------------------------------------------- the holder */

uint64_t pio_hold_begin(struct pio_arena *const *a, const uint32_t *place, uint32_t n, uint32_t doing,
			uint16_t port)
{
	uint32_t i;

	for (i = 0; i < n; i++) {
		uint32_t nobody = 0;

		/* hold.n: this thread is in a call already, which is as wrong as two threads. */
		if (hold.n == 0 && i < PIO_HOLD_MOST &&
		    __atomic_compare_exchange_n(&a[i]->held, &nobody, 1, 0, __ATOMIC_ACQUIRE, __ATOMIC_RELAXED))
			continue;
		for (uint32_t k = 0; k < i; k++) /* only what this call took */
			__atomic_store_n(&a[k]->held, 0, __ATOMIC_RELEASE);
		return end_arena(a[i], PIO_FAULT_BUSY, doing, port, PIO_NO_FRAME);
	}
	for (i = 0; i < n; i++) {
		hold.a[i] = a[i];
		hold.place[i] = place[i];
	}
	hold.doing = doing;
	hold.port = port;
	hold.n = n;
	return 0;
}

uint64_t pio_hold_end(void)
{
	uint64_t fault = 0;

	for (uint32_t i = 0; i < hold.n; i++) {
		const uint64_t f = pio_arena_fault(hold.a[i]);

		if (!fault)
			fault = f;
		__atomic_store_n(&hold.a[i]->held, 0, __ATOMIC_RELEASE);
	}
	hold.n = 0;
	return fault;
}

/* Where a is among what this thread holds, or -1. */
static int holding(const struct pio_arena *a)
{
	for (uint32_t i = 0; i < hold.n; i++)
		if (hold.a[i] == a)
			return (int)i;
	return -1;
}

/* ------------------------------------------------- what the driver calls */

static inline struct rte_mbuf *mbuf_of(const struct pio_arena *a, uint32_t frame)
{
	return (struct rte_mbuf *)(uintptr_t)(a->first + frame * a->stride);
}

/* What a loop over packets needs of the arena. It is a copy in the loop's own variables: an owner is a byte, and
 * the compiler has to take it that storing one may change anything in memory, so it would load each of these
 * again for every packet. */
struct shape {
	uint64_t first, inv;
	uint32_t frames;
	uint8_t *owner;
	struct rte_mempool *mp;
};

static __rte_always_inline struct shape shape_of(const struct pio_arena *a)
{
	return (struct shape){ .first = a->first, .inv = a->inv, .frames = a->frames, .owner = a->owner, .mp = a->mp };
}

/* The number of the frame whose mbuf this is, or one that is not below frames.
 *
 * It is off / stride without a division. inv is 2^64 / stride rounded up, by less than 1. So off * inv has the
 * quotient in its upper half, and in its lower one off % stride times inv and a little, which is less than inv
 * only if nothing is left over. That holds for an offset below 2^64 / stride. The quotient of any larger one is
 * not below frames. */
static __rte_always_inline uint64_t frame_in(const struct shape *s, const void *mbuf)
{
	const unsigned __int128 p = (unsigned __int128)((uintptr_t)mbuf - s->first) * s->inv;

	return likely((uint64_t)p < s->inv) ? (uint64_t)(p >> 64) : UINT64_MAX;
}

static inline uint64_t frame_of(const struct pio_arena *a, const void *mbuf)
{
	const struct shape s = shape_of(a);

	return frame_in(&s, mbuf);
}

/* Whether refcnt or segs is not 1. They are next to each other, and one comparison does for both. */
static __rte_always_inline int not_alone(const struct rte_mbuf *m)
{
	const uint16_t one[2] = { 1, 1 };

	_Static_assert(offsetof(struct rte_mbuf, nb_segs) == offsetof(struct rte_mbuf, refcnt) + sizeof(m->refcnt), "");
	return memcmp(&m->refcnt, one, sizeof(one)) != 0;
}

/* Whether anything is wrong with an mbuf, but for its owner and a packet's length: see the table in arena.h. */
static __rte_always_inline int odd_in(const struct rte_mempool *mp, const struct rte_mbuf *m)
{
	return not_alone(m) || m->next != NULL || m->pool != mp ||
	       ((m->ol_flags >> 56) & ((RTE_MBUF_F_EXTERNAL | RTE_MBUF_F_INDIRECT) >> 56)) ||
	       m->buf_addr != (const void *)(m + 1);
}

static inline int odd(const struct pio_arena *a, const struct rte_mbuf *m) { return odd_in(a->mp, m); }

/* The same, as a fault. With several what holds buffers together is not looked at. */
static __rte_cold uint32_t odd_what(const struct pio_arena *a, const struct rte_mbuf *m, int several)
{
	return rte_mbuf_refcnt_read(m) != 1 ? PIO_FAULT_SHARED :
	       m->ol_flags & (RTE_MBUF_F_EXTERNAL | RTE_MBUF_F_INDIRECT) ? PIO_FAULT_ELSEWHERE :
	       m->pool != a->mp ? PIO_FAULT_POOL :
	       m->buf_addr != (const void *)(m + 1) ? PIO_FAULT_BUFFER :
	       !several && m->nb_segs != 1 ? PIO_FAULT_SEGS :
	       !several && m->next != NULL ? PIO_FAULT_NEXT : 0;
}

static __rte_cold __rte_noinline void ends_here(struct pio_arena *a, uint32_t reason, uint64_t frame)
{
	end_arena(a, reason, hold.doing, hold.port, frame < a->frames ? (uint32_t)frame : PIO_NO_FRAME);
}

static __rte_cold __rte_noinline void ends_odd(struct pio_arena *a, uint64_t frame)
{
	ends_here(a, odd_what(a, mbuf_of(a, (uint32_t)frame), 0), frame);
}

static inline void set_level(struct pio_arena *a, uint32_t level)
{
	__atomic_store_n(&a->level, level, __ATOMIC_RELAXED);
}

/* Whether the driver that is being called may free what this owner has. It must be a queue of its own port.
 * A burst only gives back what its kind of queue had: one that sends has no business with a receive ring, so
 * what it takes from there was freed before, and has been taken since. The calls that set up, stop or close a
 * port free both.
 *
 * And a receive that lacked buffers has none to give back. In mlx5 the recovery from an error of the card does,
 * and gives back a wrong one, that the card may still write to. */
static inline int may_free(const struct pio_arena *a, int h, uint32_t owner)
{
	const uint32_t place = hold.place[h];

	if (hold.doing == PIO_DOING_BUILD)
		return owner == 0;
	if (owner < PIO_OWNER_QUEUE || a->queue[owner].place != place)
		return 0;
	return hold.doing == PIO_DOING_SEND ? owner != a->at[place].rx :
	       hold.doing == PIO_DOING_RECEIVE ? owner == a->at[place].rx && !hold.lacked : 1;
}

/* The driver frees. In an arena that has ended the frames stay wherever they are: nobody may
 * use them again. written is whether the mbufs are: not yet while the mempool is built. */
static __rte_always_inline int put(struct pio_arena *a, void *const *obj, unsigned n, const int written)
{
	const struct shape s = shape_of(a);
	const int h = holding(a);
	uint32_t from = 256;    /* whose the last frames were. First nobody's */
	size_t i, since = 0; /* and the first of them in a row */
	uint32_t *stack;

	if (unlikely(h < 0)) {
		end_arena(a, PIO_FAULT_FREE, 0, PIO_NO_PORT, PIO_NO_FRAME);
		return -EPERM;
	}
	if (unlikely(pio_arena_fault(a)))
		return 0;
	stack = a->stack + a->level;
	/* One after another, so that a frame that is here twice is found the second time. That is also why there
	 * is room: none of them was on the stack. */
	for (i = 0; i < n; i++) {
		const uint64_t f = frame_in(&s, obj[i]);
		uint32_t owner;

		if (unlikely(f >= s.frames)) {
			ends_here(a, PIO_FAULT_ALIEN, f);
			break;
		}
		owner = s.owner[f];
		if (unlikely(owner != from)) {
			if (unlikely(!may_free(a, h, owner))) {
				ends_here(a, PIO_FAULT_EXTRA, f);
				break;
			}
			a->queue[from].out -= (uint32_t)(i - since);
			from = owner;
			since = i;
		}
		if (unlikely(written && odd_in(s.mp, obj[i]))) {
			ends_odd(a, f);
			break;
		}
		s.owner[f] = PIO_OWNER_POOL;
		stack[i] = (uint32_t)f;
	}
	/* Those before a wrong one have come back. */
	a->queue[from].out -= (uint32_t)(i - since);
	set_level(a, a->level + (uint32_t)i);
	return likely(i == n) ? 0 : -EPERM;
}

int pio_arena_enqueue(struct rte_mempool *mp, void *const *obj, unsigned n)
{
	return unlikely(hold.doing == PIO_DOING_BUILD) ? put(mp->pool_config, obj, n, 0) : put(mp->pool_config, obj, n, 1);
}

/* Takes n frames off the stack for a new owner. There are as many. After a fault all are where they were. */
static inline int pop(struct pio_arena *a, uint32_t *frames, uint32_t n, uint8_t owner)
{
	const uint32_t *top = a->stack + a->level;

	for (uint32_t i = 0; i < n; i++) {
		const uint32_t f = *--top; /* last in, first out */

		if (unlikely(a->owner[f] != PIO_OWNER_POOL)) {
			ends_here(a, PIO_FAULT_STACK, f);
			while (i-- > 0)
				a->owner[frames[i]] = PIO_OWNER_POOL;
			return -1;
		}
		a->owner[f] = owner;
		frames[i] = f;
	}
	set_level(a, a->level - n);
	return 0;
}

/* The driver takes buffers to receive into: all of them or none. Every mbuf was right when its frame came to
 * the stack. So only what a receive starts from is written here, in the first line of the mbuf, which the
 * driver needs anyway. */
int pio_arena_dequeue(struct rte_mempool *mp, void **obj, unsigned n)
{
	const uint16_t word[4] = { RTE_PKTMBUF_HEADROOM, 1, 1, RTE_MBUF_PORT_INVALID };
	struct pio_arena *a = mp->pool_config;
	const struct shape s = shape_of(a);
	const uint64_t stride = a->stride;
	const int h = holding(a);
	const uint32_t *top;
	uint8_t rx;

	if (unlikely(h < 0)) {
		end_arena(a, PIO_FAULT_TAKE, 0, PIO_NO_PORT, PIO_NO_FRAME);
		return -EPERM;
	}
	if (unlikely(pio_arena_fault(a)))
		return -ENOENT;
	/* As in may_free. */
	if (unlikely(hold.doing == PIO_DOING_SEND)) {
		ends_here(a, PIO_FAULT_TOOK, PIO_NO_FRAME);
		return -ENOENT;
	}
	rx = a->at[hold.place[h]].rx;
	if (unlikely(rx == 0 || a->queue[rx].most - a->queue[rx].out < n)) {
		ends_here(a, PIO_FAULT_OVER, PIO_NO_FRAME);
		return -ENOENT;
	}
	if (unlikely(a->level < n)) {
		hold.lacked = 1;
		return -ENOENT;
	}
	top = a->stack + a->level;
	for (unsigned i = 0; i < n; i++) {
		const uint32_t f = *--top; /* last in, first out */
		struct rte_mbuf *m;

		if (unlikely(s.owner[f] != PIO_OWNER_POOL)) {
			ends_here(a, PIO_FAULT_STACK, f);
			while (i-- > 0) /* after a fault all are where they were */
				s.owner[*++top] = PIO_OWNER_POOL;
			return -ENOENT;
		}
		s.owner[f] = rx;
		m = (struct rte_mbuf *)(uintptr_t)(s.first + f * stride);
		memcpy(&m->rearm_data, word, sizeof(word));
		obj[i] = m;
	}
	a->queue[rx].out += n;
	set_level(a, a->level - n);
	return 0;
}

/* Looks at each frame that is on the stack: it has to be free and there once, and its mbuf as whenever a frame
 * changes hands. Returns the first that is not, or PIO_NO_FRAME. */
static uint32_t wrong_on_stack(struct pio_arena *a)
{
	uint32_t i, wrong = PIO_NO_FRAME;

	/* A frame that was seen is nobody's for a moment. */
	for (i = 0; i < a->level && a->stack[i] < a->frames && a->owner[a->stack[i]] == PIO_OWNER_POOL; i++) {
		a->owner[a->stack[i]] = 0;
		if (wrong == PIO_NO_FRAME && odd(a, mbuf_of(a, a->stack[i])))
			wrong = a->stack[i];
	}
	if (i < a->level && wrong == PIO_NO_FRAME)
		wrong = a->stack[i];
	while (i-- > 0)
		a->owner[a->stack[i]] = PIO_OWNER_POOL;
	return wrong;
}

/* ------------------------------------------------------- the arena's life */

static void free_arena(struct pio_arena *a)
{
	if (a) {
		rte_free(a->stack);
		rte_free(a->owner);
		rte_free(a->packet);
	}
	rte_free(a);
}

int pio_arena_new(const char *name, void *vaddr, uint64_t page_size, uint32_t n, uint32_t stride,
		  uint32_t room, int socket, void **mp, struct pio_arena **out, char *err, size_t errlen)
{
	struct pio_arena *a;
	const uint32_t place = 0;
	int rc;

	if (n >= PIO_NO_FRAME) {
		snprintf(err, errlen, "%u frames, and an arena has %u at most", n, PIO_NO_FRAME - 1);
		return -1;
	}
	if (room > UINT16_MAX) {
		snprintf(err, errlen, "frames of %u bytes, and a packet starts and ends within %u", room, UINT16_MAX);
		return -1;
	}
	a = rte_zmalloc_socket(NULL, sizeof(*a), RTE_CACHE_LINE_SIZE, socket);
	if (a)
		a->stack = rte_zmalloc_socket(NULL, (size_t)n * sizeof(*a->stack), RTE_CACHE_LINE_SIZE, socket);
	if (a)
		a->owner = rte_zmalloc_socket(NULL, n, RTE_CACHE_LINE_SIZE, socket);
	if (a)
		a->packet = rte_zmalloc_socket(NULL, (size_t)n * sizeof(*a->packet), RTE_CACHE_LINE_SIZE, socket);
	if (!a || !a->stack || !a->owner || !a->packet) {
		free_arena(a);
		snprintf(err, errlen, "allocating what belongs to %u frames", n);
		return -1;
	}
	a->frames = n;
	a->queue[0].out = n; /* nobody has them until they are on the stack */
	a->stride = stride;
	a->first = (uintptr_t)vaddr + PIO_OBJ_HEADER;
	a->inv = UINT64_MAX / stride + 1;
	a->buffer = room;
	/* Building the mempool frees every frame into the stack. */
	if (pio_hold_begin(&a, &place, 1, PIO_DOING_BUILD, PIO_NO_PORT) != 0) {
		snprintf(err, errlen, "this thread is in another call");
		rc = -1;
	} else {
		rc = pio_mempool_build(name, vaddr, page_size, n, stride, room, socket, 1, a,
				       (struct rte_mempool **)mp, err, errlen);
		if (pio_hold_end() != 0 && rc == 0) {
			rte_mempool_free(*mp);
			snprintf(err, errlen, "the mempool library did not hand out the frames of the region");
			rc = -1;
		}
	}
	if (rc != 0) {
		free_arena(a);
		return -1;
	}
	a->mp = *mp;
	if (wrong_on_stack(a) != PIO_NO_FRAME) {
		rte_mempool_free(*mp);
		free_arena(a);
		snprintf(err, errlen, "the mempool library did not write the mbufs as they have to be");
		return -1;
	}
	*out = a;
	return 0;
}

void pio_arena_free(void *mp, struct pio_arena *a)
{
	rte_mempool_free(mp);
	free_arena(a);
}

/* Gives a queue of the port in this place the next free number as an owner. There is one. */
static uint8_t new_owner(struct pio_arena *a, uint32_t place, uint32_t most)
{
	uint32_t i = PIO_OWNER_QUEUE;

	while (a->queue[i].used)
		i++;
	a->queue[i].used = 1;
	a->queue[i].place = place;
	a->queue[i].most = most;
	a->queue[i].out = 0;
	return (uint8_t)i;
}

int pio_arena_book(struct pio_arena *a, uint16_t port, uint32_t rx_most, uint32_t ntx, uint32_t tx_most,
		   uint8_t *rx, uint8_t *tx)
{
	const uint32_t place = 0;
	uint32_t left = 0;
	int got = 0;

	if (pio_hold_begin(&a, &place, 1, PIO_DOING_BOOK, port) != 0)
		return -1;
	for (uint32_t i = PIO_OWNER_QUEUE; i < 256; i++)
		left += !a->queue[i].used;
	while (got < PIO_ARENA_PORTS && a->at[got].used)
		got++;
	if (got == PIO_ARENA_PORTS) {
		got = -1;
	} else if (left < ntx + (rx_most > 0)) {
		got = -2;
	} else {
		a->at[got].used = 1;
		a->at[got].port = port;
		*rx = a->at[got].rx = rx_most > 0 ? new_owner(a, (uint32_t)got, rx_most) : 0;
		for (uint32_t i = 0; i < ntx; i++)
			tx[i] = new_owner(a, (uint32_t)got, tx_most);
	}
	if (pio_hold_end() != 0)
		return -1;
	return got;
}

uint64_t pio_arena_unbook(struct pio_arena *a, uint32_t place)
{
	uint32_t out = 0;
	uint64_t fault = pio_hold_begin(&a, &place, 1, PIO_DOING_CLOSE, a->at[place].port);

	if (fault)
		return fault;
	for (uint32_t i = PIO_OWNER_QUEUE; i < 256; i++)
		if (a->queue[i].used && a->queue[i].place == place)
			out |= a->queue[i].out;
	if (out != 0) {
		uint32_t f = 0;

		while (f < a->frames && (a->owner[f] < PIO_OWNER_QUEUE || a->queue[a->owner[f]].place != place))
			f++;
		ends_here(a, PIO_FAULT_MISSING, f);
	} else {
		for (uint32_t i = PIO_OWNER_QUEUE; i < 256; i++)
			if (a->queue[i].place == place)
				a->queue[i].used = 0;
		a->at[place].used = 0;
	}
	return pio_hold_end();
}

uint64_t pio_arena_check(struct pio_arena *a, uint32_t *kept)
{
	const uint32_t place = 0;
	uint32_t wrong;
	uint64_t fault = pio_hold_begin(&a, &place, 1, PIO_DOING_CHECK, PIO_NO_PORT);

	if (fault)
		return fault;
	/* All on it and each once is all there are. */
	wrong = wrong_on_stack(a);
	*kept = 0;
	for (uint32_t f = 0; f < a->frames; f++)
		*kept += a->owner[f] == PIO_OWNER_CALLER;
	if (a->level + *kept != a->frames || wrong != PIO_NO_FRAME) {
		for (uint32_t f = 0; f < a->frames && wrong == PIO_NO_FRAME; f++)
			if (a->owner[f] != PIO_OWNER_POOL)
				wrong = f;
		ends_here(a, PIO_FAULT_CENSUS, wrong);
	}
	return pio_hold_end();
}

int pio_simd_bits(void) { return rte_vect_get_max_simd_bitwidth(); }

/* ----------------------------------------------------------------- packets */

/* For a call that moves packets or the caller's frames. pio_hold_begin lets one hold an arena that has
 * ended, for closing. Here that is refused, before anything is touched. */
static inline uint64_t begin(struct pio_arena *a, uint32_t place, uint32_t doing, uint16_t port)
{
	uint64_t fault = pio_arena_fault(a);

	if (unlikely(fault))
		return fault;
	fault = pio_hold_begin(&a, &place, 1, doing, port);
	if (unlikely(fault))
		return fault;
	/* It may have ended since: then this call has come too late. The first look is so that a call on an ended
	 * arena is not in the way of the port that closes. */
	if (unlikely(pio_arena_fault(a)))
		return pio_hold_end();
	return 0;
}

/* Whether the port was closed since the queue was set up, and not by its device: that one closes the queue, too. Its
 * number may be another device's by now. */
static __rte_always_inline int gone(struct pio_arena *a, uintptr_t life, uint64_t was)
{
	if (likely(!life || __atomic_load_n((const uint64_t *)life, __ATOMIC_ACQUIRE) == was))
		return 0;
	ends_here(a, PIO_FAULT_GONE, PIO_NO_FRAME);
	return 1;
}

static inline struct pio_arena_result failed(uint64_t fault) { return (struct pio_arena_result){ .fault = fault }; }

_Static_assert(PIO_ARENA_STEP % 8 == 0 && PIO_ARENA_BURST % PIO_ARENA_STEP == 0, "or a driver may never give all it is asked for");

/* As pio_checksums in burst.c, for the copying queues. */
static inline uint16_t checksums(uint64_t flags)
{
	if ((flags & RTE_MBUF_F_RX_IP_CKSUM_MASK) != RTE_MBUF_F_RX_IP_CKSUM_GOOD)
		return 0;
	if ((flags & RTE_MBUF_F_RX_L4_CKSUM_MASK) != RTE_MBUF_F_RX_L4_CKSUM_GOOD)
		return PIO_PACKET_L3_CHECKSUM_OK;
	return PIO_PACKET_L3_CHECKSUM_OK | PIO_PACKET_CHECKSUM_OK;
}

/* A delivered buffer that is not a packet as it should be. If it is an empty one or the first of several, all of
 * its buffers go back to the stack. Everything else is a fault, and then nothing has changed. */
static __rte_cold __rte_noinline int odd_packet(struct pio_arena *a, struct pio_arena_rx *q, struct rte_mbuf *first,
						uint32_t frame)
{
	struct rte_mbuf *m = first, *next;
	uint32_t left = first->nb_segs, why;

	if (first->nb_segs == 1 && first->data_len > 0) {
		why = odd_what(a, first, 0);
		ends_here(a, why ? why : PIO_FAULT_LENGTH, frame);
		return -1;
	}
	for (; m != NULL && left > 0; left--, m = m->next) {
		const uint64_t f = frame_of(a, m);

		if (f >= a->frames)
			why = PIO_FAULT_ALIEN;
		else if (a->owner[f] != q->owner)
			why = PIO_FAULT_GAVE;
		else
			why = odd_what(a, m, 1);
		if (why) {
			ends_here(a, why, f);
			return -1;
		}
	}
	if (m != NULL || left > 0) {
		ends_here(a, PIO_FAULT_SEGS, frame);
		return -1;
	}
	/* So many of them, and then NULL: none is there twice. */
	q->dropped++;
	for (m = first; m != NULL; m = next) {
		const uint32_t f = (uint32_t)frame_of(a, m);

		next = m->next;
		m->next = NULL;
		m->nb_segs = 1;
		a->owner[f] = PIO_OWNER_POOL;
		a->queue[q->owner].out--;
		a->stack[a->level] = f; /* there is room: this frame was not on it */
		set_level(a, a->level + 1);
	}
	return 0;
}

/* Makes what the driver delivered the caller's packets, and returns how many these are, or -1 after a fault.
 * ask is a constant where it is called, so that a queue that does not ask for checksums does not pay for them. */
static __rte_always_inline int received(struct pio_arena *a, struct pio_arena_rx *q, struct rte_mbuf **mbufs,
					uint32_t got, uint32_t *frames, uint64_t *sum, const int ask)
{
	const struct shape s = shape_of(a);
	struct pio_packet *const packet = a->packet;
	const uint32_t buffer = a->buffer;
	const uint16_t tag = q->tag;
	const uint8_t owner = q->owner;
	uint64_t bytes = 0;
	uint32_t n = 0, i;

	for (i = 0; i < got; i++) {
		struct rte_mbuf *m = mbufs[i];
		const uint64_t f = frame_in(&s, m);
		uint32_t off, len;

		if (i + 4 < got) {
			rte_prefetch0(mbufs[i + 4]);
			rte_prefetch0(&mbufs[i + 4]->next);
		}
		/* First of all, because until then m may point anywhere. */
		if (unlikely(f >= s.frames)) {
			ends_here(a, PIO_FAULT_ALIEN, f);
			break;
		}
		if (unlikely(s.owner[f] != owner)) {
			ends_here(a, PIO_FAULT_GAVE, f);
			break;
		}
		off = m->data_off;
		len = m->data_len;
		if (unlikely(odd_in(s.mp, m) || m->pkt_len != len || len == 0 || off + len > buffer)) {
			if (odd_packet(a, q, m, (uint32_t)f) != 0)
				break;
			continue;
		}
		s.owner[f] = PIO_OWNER_CALLER;
		packet[f] = (struct pio_packet){ .offset = (uint16_t)off, .length = (uint16_t)len, .tag = tag,
						       .options = ask ? checksums(m->ol_flags) : 0 };
		frames[n++] = (uint32_t)f;
		bytes += len;
	}
	*sum += bytes;
	a->queue[owner].out -= n;
	return likely(i == got) ? (int)n : -1;
}

static __rte_always_inline struct pio_arena_result bursts(struct pio_arena_rx *q, uint32_t *frames, uint32_t most,
							  const uint32_t burst)
{
	struct rte_mbuf *mbufs[PIO_ARENA_BURST];
	struct pio_arena *a = q->a;
	struct pio_arena_result r = { .fault = begin(a, q->place, PIO_DOING_RECEIVE, q->port) };
	uint32_t got = burst;
	int k;

	if (unlikely(r.fault))
		return r;
	if (unlikely(gone(a, q->life, q->was)))
		return failed(pio_hold_end());
	hold.lacked = 0;
	/* A burst that lacks no more than three packets does not mean that no more wait: the vector functions of
	 * mlx5 give out what the card has compressed in fours, and leave the rest of a burst that ends between. */
	for (; got > burst - 4 && most >= burst; most -= got) {
		got = rte_eth_rx_burst(q->port, q->queue, mbufs, burst);
		if (unlikely(got > burst))
			ends_here(a, PIO_FAULT_COUNT, PIO_NO_FRAME);
		if (unlikely(pio_arena_fault(a)))
			break;
		/* Whoever receives a packet reads its headers next, and they are still on their way from
		 * memory. This is a hint: it is right for where a driver usually puts a packet. */
		for (uint32_t i = 0; i < got; i++)
			__builtin_prefetch((uint8_t *)mbufs[i] + sizeof(struct rte_mbuf) + RTE_PKTMBUF_HEADROOM);
		k = q->checksums ? received(a, q, mbufs, got, frames + r.n, &r.bytes, 1) :
				   received(a, q, mbufs, got, frames + r.n, &r.bytes, 0);
		/* Or it has ended while the packets were looked at. */
		if (unlikely(k < 0 || pio_arena_fault(a)))
			break;
		r.n += (uint32_t)k;
	}
	r.fault = pio_hold_end();
	return unlikely(r.fault) ? failed(r.fault) : r;
}

/* The usual burst is a constant for the compiler. */
struct pio_arena_result pio_arena_receive(struct pio_arena_rx *q, uint32_t *frames, uint32_t most)
{
	return q->burst == PIO_ARENA_BURST ? bursts(q, frames, most, PIO_ARENA_BURST) : bursts(q, frames, most, q->burst);
}

/* Takes the frames of n packets from the caller for a queue, describes the packets to the driver, and has their
 * mbufs in mbufs. It returns n, or the number of the first packet that cannot be sent, or that ended the arena.
 * Then all of them are the caller's again. */
static inline uint32_t claim(struct pio_arena *a, uint8_t owner, uint32_t longest, const uint32_t *frames,
			     uint32_t n, struct rte_mbuf **mbufs, uint64_t *bytes)
{
	const struct shape s = shape_of(a);
	const struct pio_packet *const packet = a->packet;
	const uint64_t stride = a->stride;
	const uint32_t buffer = a->buffer, range = longest - PIO_ARENA_LEAST;
	uint64_t sum = 0;
	uint32_t i;

	for (i = 0; i < n; i++) {
		const uint32_t f = frames[i];
		struct rte_mbuf *m;
		struct pio_packet p;

		/* It may be no frame at all. Then it is a hint for nothing. */
		if (i + 4 < n)
			__builtin_prefetch((void *)(uintptr_t)(s.first + frames[i + 4] * stride), 1);
		/* Whose it is comes first: only the caller's own entries say anything. */
		if (unlikely(f >= s.frames || s.owner[f] != PIO_OWNER_CALLER)) {
			ends_here(a, PIO_FAULT_SENT, f);
			break;
		}
		p = packet[f];
		if (unlikely(p.length - (uint32_t)PIO_ARENA_LEAST > range || (uint32_t)p.offset + p.length > buffer))
			break;
		m = (struct rte_mbuf *)(uintptr_t)(s.first + f * stride);
		if (unlikely(not_alone(m))) {
			ends_odd(a, f);
			break;
		}
		s.owner[f] = owner;
		mbufs[i] = m;
		m->data_off = p.offset;
		m->ol_flags = 0;
		m->pkt_len = p.length;
		m->data_len = p.length;
		sum += p.length;
	}
	*bytes = sum;
	if (unlikely(i < n))
		for (uint32_t k = 0; k < i; k++)
			s.owner[frames[k]] = PIO_OWNER_CALLER;
	return i;
}

struct pio_arena_result pio_arena_send(struct pio_arena_tx *q, const uint32_t *frames, uint32_t n)
{
	struct rte_mbuf *mbufs[PIO_ARENA_BATCH];
	struct pio_arena *a = q->a;
	uint32_t *out = &a->queue[q->owner].out;
	struct pio_arena_result r = { .fault = begin(a, q->place, PIO_DOING_SEND, q->port) };
	uint32_t claimed;

	if (unlikely(r.fault))
		return r;
	if (unlikely(gone(a, q->life, q->was)))
		return failed(pio_hold_end());
	n = RTE_MIN(n, (uint32_t)PIO_ARENA_BATCH);
	claimed = claim(a, q->owner, q->longest, frames, n, mbufs, &r.bytes);
	if (unlikely(claimed < n)) {
		r.fault = pio_hold_end();
		r.bad = r.fault ? 0 : claimed + 1;
		r.bytes = 0;
		return r;
	}
	/* The arena may have ended meanwhile. Then the driver is not asked. */
	if (unlikely(pio_arena_fault(a))) {
		for (uint32_t i = 0; i < n; i++)
			a->owner[frames[i]] = PIO_OWNER_CALLER;
	} else if (likely(n > 0)) {
		/* All of them count before the burst, because the driver may free them within it. */
		*out += n;
		r.n = rte_eth_tx_burst(q->port, q->queue, mbufs, (uint16_t)n);
		if (unlikely(r.n > n))
			ends_here(a, PIO_FAULT_COUNT, PIO_NO_FRAME);
		/* What it did not take is the caller's again, if the driver has left it alone. frames
		 * says which frames these were, whatever is in mbufs now. */
		for (uint32_t i = r.n; i < n; i++) {
			const uint32_t f = frames[i];

			if (unlikely(mbufs[i] != mbuf_of(a, f) || a->owner[f] != q->owner)) {
				ends_here(a, PIO_FAULT_REFUSED, f);
				break;
			}
			if (unlikely(odd(a, mbufs[i]))) {
				ends_odd(a, f);
				break;
			}
			a->owner[f] = PIO_OWNER_CALLER;
			r.bytes -= a->packet[f].length;
			--*out;
		}
		/* The others are in its ring, or were freed. */
		if (unlikely(*out > a->queue[q->owner].most))
			ends_here(a, PIO_FAULT_OVER, PIO_NO_FRAME);
	}
	r.fault = pio_hold_end();
	return unlikely(r.fault) ? failed(r.fault) : r;
}

struct pio_arena_result pio_arena_alloc(struct pio_arena *a, uint32_t *frames, uint32_t n)
{
	struct pio_arena_result r = { .fault = begin(a, 0, PIO_DOING_ALLOC, PIO_NO_PORT) };

	if (unlikely(r.fault))
		return r;
	r.n = RTE_MIN(n, a->level);
	if (unlikely(pop(a, frames, r.n, PIO_OWNER_CALLER) != 0))
		return failed(pio_hold_end());
	for (uint32_t i = 0; i < r.n; i++) {
		if (unlikely(odd(a, mbuf_of(a, frames[i])))) {
			ends_odd(a, frames[i]);
			break;
		}
		/* Not what the last owner had in it: that would go out as this one's. */
		a->packet[frames[i]] = (struct pio_packet){ .offset = RTE_PKTMBUF_HEADROOM };
	}
	r.fault = pio_hold_end();
	return unlikely(r.fault) ? failed(r.fault) : r;
}

uint64_t pio_arena_release(struct pio_arena *a, const uint32_t *frames, uint32_t n)
{
	const uint64_t fault = begin(a, 0, PIO_DOING_RELEASE, PIO_NO_PORT);
	uint32_t *stack, i;

	if (unlikely(fault))
		return fault;
	stack = a->stack + a->level;
	for (i = 0; i < n; i++) {
		const uint32_t f = frames[i];

		if (unlikely(f >= a->frames || a->owner[f] != PIO_OWNER_CALLER)) {
			ends_here(a, PIO_FAULT_FREED, f);
			break;
		}
		if (unlikely(odd(a, mbuf_of(a, f)))) {
			ends_odd(a, f);
			break;
		}
		a->owner[f] = PIO_OWNER_POOL;
		stack[i] = f; /* there is room: this frame was not on it */
	}
	if (likely(i == n))
		set_level(a, a->level + n);
	else
		while (i-- > 0)
			a->owner[frames[i]] = PIO_OWNER_CALLER;
	return pio_hold_end();
}

struct pio_arena_result pio_arena_recover(struct pio_arena *a, const uint32_t *kept, uint32_t n)
{
	struct pio_arena_result r = { .fault = begin(a, 0, PIO_DOING_RECOVER, PIO_NO_PORT) };
	uint32_t i, wrong = PIO_NO_FRAME, level;

	if (r.fault)
		return r;
	/* They are nobody's for a moment, so that one that is named twice is found. */
	for (i = 0; i < n && kept[i] < a->frames && a->owner[kept[i]] == PIO_OWNER_CALLER; i++)
		a->owner[kept[i]] = 0;
	for (uint32_t f = 0; f < a->frames && i == n && wrong == PIO_NO_FRAME; f++)
		if (a->owner[f] == PIO_OWNER_CALLER && odd(a, mbuf_of(a, f)))
			wrong = f;
	level = a->level;
	for (uint32_t f = 0; f < a->frames && i == n && wrong == PIO_NO_FRAME; f++)
		if (a->owner[f] == PIO_OWNER_CALLER) {
			a->owner[f] = PIO_OWNER_POOL;
			a->stack[level++] = f;
		}
	for (uint32_t k = 0; k < i; k++)
		a->owner[kept[k]] = PIO_OWNER_CALLER;
	if (i < n)
		ends_here(a, PIO_FAULT_KEPT, kept[i]);
	else if (wrong != PIO_NO_FRAME)
		ends_odd(a, wrong);
	r.n = level - a->level;
	set_level(a, level);
	r.fault = pio_hold_end();
	return r.fault ? failed(r.fault) : r;
}

uint32_t pio_arena_out(struct pio_arena *a, uint8_t owner) { return a->queue[owner].out; }

struct pio_packet *pio_arena_packets(struct pio_arena *a) { return a->packet; }

uint8_t *pio_arena_owners(struct pio_arena *a) { return a->owner; }

uint64_t pio_arena_audit(struct pio_arena *a)
{
	uint64_t fault = begin(a, 0, PIO_DOING_CHECK, PIO_NO_PORT);
	uint32_t has[256] = { 0 }, wrong;
	int right;

	if (fault)
		return fault;
	wrong = wrong_on_stack(a);
	for (uint32_t f = 0; f < a->frames; f++) {
		has[a->owner[f]]++;
		if (a->owner[f] == 0 && wrong == PIO_NO_FRAME)
			wrong = f;
	}
	/* If only a count is wrong, nobody can say which frame it is about. */
	right = wrong == PIO_NO_FRAME && a->level == has[PIO_OWNER_POOL];
	for (uint32_t i = PIO_OWNER_QUEUE; i < 256; i++)
		right &= has[i] == (a->queue[i].used ? a->queue[i].out : 0);
	if (!right)
		ends_here(a, PIO_FAULT_CENSUS, wrong);
	return pio_hold_end();
}
