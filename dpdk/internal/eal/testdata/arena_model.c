/* An arena against a model of it. TestArenaAgainstAModel builds and runs this.
 *
 * The model says who has each frame, and it follows from what arena.h promises and not from arena.c. Two cards
 * and a caller do what they may, and what they must not, and after each call all that can be seen of the arena is
 * compared: what the call returned, every owner, every count, the order of the stack, and the fault with its
 * reason, frame and owner. "arena_model all 3" does every sequence of three steps, "arena_model random 1000 7"
 * a thousand long ones from the seed 7. */
#include "../shim.c"

/* So that something can happen between the moment when a call looks whether the arena has ended and the one when
 * it takes the hold. */
static void between(const void *word);
#define __atomic_compare_exchange_n(word, ...) (between(word), __atomic_compare_exchange_n(word, __VA_ARGS__))
/* And right after a look that found nothing. */
static void looked(const void *word);
#define __atomic_load_n(word, order) ({ __auto_type is = __atomic_load_n(word, order); looked(word); is; })
#include "../arena.c"
#undef __atomic_compare_exchange_n
#undef __atomic_load_n

#include <pthread.h>
#include <stdarg.h>
#include <stdlib.h>

#define PORTS  2
#define SENDS  2 /* send queues of a port */
#define FRAMES 512
#define BUFFER 256
#define STRIDE (PIO_OBJ_HEADER + sizeof(struct rte_mbuf) + BUFFER)
#define OFFSET 100 /* where the caller's packets start */
#define LENGTH 60

static struct pio_arena arena, *const a = &arena;
static struct rte_mempool pool;
static char *mem;
static struct pio_arena_rx rx[PORTS];
static struct pio_arena_tx tx[PORTS][SENDS];
static uint32_t frames, depth, ahead; /* ahead: how many buffers the driver may have beyond its ring */

/* ---------------------------------------------------------------- the model */

enum { NOBODY, POOL, CALLER, RX, TX = RX + PORTS }; /* RX + port, TX + port * SENDS + queue */

struct list {
	uint32_t n, f[FRAMES * 4];
};

static int has[FRAMES];      /* who has the frame */
static struct list stack;    /* what is freed last is used first */
static struct list mine;     /* what the caller has */
static struct list ring[PORTS], sent[PORTS][SENDS]; /* what is really in the cards */
static uint32_t freed[PORTS]; /* the last frame that a send queue has freed, or PIO_NO_FRAME */

/* What the arena's fault has to be. 0 is none. */
static struct {
	uint32_t reason, frame, owner;
	uint64_t seen;
	/* The entries when the arena was first compared after that: from then on none may change. */
	int compared;
	struct pio_packet packet[FRAMES];
} fault;

static int retires; /* another port that has the arena finds a fault, in the middle of the next call */

/* Another thread ends the arena right after a look at the fault: the one behind the first burst of a receive, so
 * while its packets are handled, or the last one of begin, so while a send gets its packets ready. */
static enum { NOT_LATE, LATE_RECEIVE, LATE_SEND, NOW } late;

static void between(const void *word)
{
	if (word == &arena.held && late == LATE_SEND)
		late = NOW;
	if (word != &arena.held || !retires)
		return;
	retires = 0;
	pio_arena_retire(a, 0);
}

/* A driver freed a frame and uses it on. If the same queue gets that frame again meanwhile, nobody can tell. */
static int unknowable;

static uint64_t sequences, calls, seen[PIO_FAULTS];
static const char *path[16];
static uint32_t steps;

static __attribute__((noreturn, format(printf, 1, 2))) void wrong(const char *fmt, ...)
{
	va_list ap;

	va_start(ap, fmt);
	vprintf(fmt, ap);
	va_end(ap);
	printf("\n  the last of %u steps:", steps);
	for (uint32_t i = steps > RTE_DIM(path) ? steps - RTE_DIM(path) : 0; i < steps; i++)
		printf(" %s;", path[i % RTE_DIM(path)]);
	printf("\n");
	exit(1);
}

static struct rte_mbuf *mbuf(uint32_t f) { return (void *)(mem + PIO_OBJ_HEADER + (size_t)f * STRIDE); }

/* The frame of an mbuf, or PIO_NO_FRAME. */
static uint32_t frame(const void *m)
{
	const ptrdiff_t off = (const char *)m - mem - PIO_OBJ_HEADER;

	return off < 0 || off % STRIDE || off / STRIDE >= frames ? PIO_NO_FRAME : (uint32_t)(off / STRIDE);
}

static uint32_t number_of(int who)
{
	return who < RX ? (uint32_t)who : who < TX ? rx[who - RX].owner : tx[(who - TX) / SENDS][(who - TX) % SENDS].owner;
}

static uint32_t count(int who)
{
	uint32_t n = 0;

	for (uint32_t f = 0; f < frames; f++)
		n += has[f] == who;
	return n;
}

static void ends(uint32_t reason, uint32_t f)
{
	if (fault.reason)
		return;
	fault.reason = reason;
	fault.frame = f < frames ? f : PIO_NO_FRAME;
	fault.owner = f < frames ? number_of(has[f]) : 0;
}

static void looked(const void *word)
{
	if (word != &arena.fault || late != NOW)
		return;
	late = NOT_LATE;
	pio_arena_retire(a, 0);
	ends(PIO_FAULT_RETIRED, PIO_NO_FRAME);
}

static void push(struct list *l, uint32_t f) { l->f[l->n++] = f; }

static uint32_t shift(struct list *l)
{
	const uint32_t f = l->f[0];

	memmove(l->f, l->f + 1, --l->n * sizeof(*l->f));
	return f;
}

static void to_pool(uint32_t f)
{
	has[f] = POOL;
	push(&stack, f);
}

/* ------------------------------------------------------------- the drivers */

enum { SENDING, RECEIVING, OTHER };

/* What a receive does wrong, or unusually. */
enum rx_trick {
	RX_FINE, RX_FREES_ITS_RING, RX_FREES_AGAIN, RX_GIVES_FREE, RX_GIVES_OTHER_PORTS, RX_GIVES_TWICE, RX_GIVES_CALLERS,
	RX_GIVES_SENT, RX_GIVES_ALIEN, RX_LOSES, RX_TAKES_TOO_MANY, RX_CHAIN, RX_CHAIN_LIES, RX_SHARED, RX_EMPTY, RX_EXTERNAL,
	RX_TOO_LONG, RX_OTHER_POOL, RX_COUNTS_WRONG, RX_CALLS_BACK, RX_THREAD, RX_LINK, RX_LONGER, RX_ALL_EMPTY, RX_OTHER_BUFFER,
	RX_FREES_SHARED, RX_LACKS_AND_FREES
};

static struct {
	enum rx_trick trick;
	uint32_t packets, refill;
	struct list delivered; /* what the caller is to get */
	uint32_t dropped;
	uint64_t bytes;
	uint32_t asked;
	int lacked;     /* it wanted more buffers than there were */
	uint32_t after; /* how often it was asked again after a fault */
} receiving;

/* What is wrong with an mbuf, by the table in arena.h. */
static uint32_t odd_mbuf(const struct rte_mbuf *m, int several)
{
	if (rte_mbuf_refcnt_read(m) != 1)
		return PIO_FAULT_SHARED;
	if (m->ol_flags & (RTE_MBUF_F_EXTERNAL | RTE_MBUF_F_INDIRECT))
		return PIO_FAULT_ELSEWHERE;
	if (m->pool != &pool)
		return PIO_FAULT_POOL;
	if (m->buf_addr != (const void *)(m + 1))
		return PIO_FAULT_BUFFER;
	if (several)
		return 0;
	return m->nb_segs != 1 ? PIO_FAULT_SEGS : m->next ? PIO_FAULT_NEXT : 0;
}

/* The driver of a port gives n buffers back in one call. */
static void gives(int port, int doing, struct rte_mbuf **m, uint32_t n)
{
	pio_arena_enqueue(&pool, (void **)m, n);
	for (uint32_t i = 0; i < n && !fault.reason; i++) {
		const uint32_t f = frame(m[i]);

		if (f == PIO_NO_FRAME)
			ends(PIO_FAULT_ALIEN, f);
		else if ((doing != SENDING && has[f] == RX + port && !(doing == RECEIVING && receiving.lacked)) ||
			 (doing != RECEIVING && has[f] >= TX && (has[f] - TX) / SENDS == port)) {
			if (odd_mbuf(m[i], 0))
				ends(odd_mbuf(m[i], 0), f);
			else
				to_pool(f);
		} else {
			ends(PIO_FAULT_EXTRA, f);
		}
	}
}

static void give(int port, int doing, uint32_t f)
{
	struct rte_mbuf *m = mbuf(f);

	gives(port, doing, &m, 1);
}

/* It takes n buffers, all or none. */
static int takes(int port, int doing, uint32_t n)
{
	struct rte_mbuf *m[FRAMES];
	const int rc = pio_arena_dequeue(&pool, (void **)m, n);

	if (doing == SENDING)
		ends(PIO_FAULT_TOOK, PIO_NO_FRAME);
	if (!fault.reason && count(RX + port) + n > depth + ahead)
		ends(PIO_FAULT_OVER, PIO_NO_FRAME);
	if (fault.reason || stack.n < n) {
		receiving.lacked = 1;
		if (rc == 0)
			wrong("the driver got %u buffers that it must not have", n);
		return 0;
	}
	if (rc != 0)
		wrong("%u frames are free, and the driver did not get %u", stack.n, n);
	for (uint32_t i = 0; i < n; i++) {
		const uint32_t f = frame(m[i]);

		if (f == PIO_NO_FRAME || has[f] != POOL || stack.f[--stack.n] != f)
			wrong("the driver got frame %u, and it was not the next one", f);
		if (rte_mbuf_refcnt_read(m[i]) != 1 || m[i]->nb_segs != 1 || m[i]->next || m[i]->pool != &pool ||
		    m[i]->data_off != RTE_PKTMBUF_HEADROOM)
			wrong("frame %u is not as a driver expects it", f);
		has[f] = RX + port;
		push(&ring[port], f);
	}
	return 1;
}

static void *stranger(void *m)
{
	pio_arena_enqueue(&pool, &m, 1);
	return NULL;
}

/* A thread of the driver's own frees something. */
static void on_another_thread(struct rte_mbuf *m)
{
	pthread_t t;

	pthread_create(&t, NULL, stranger, m);
	pthread_join(t, NULL);
	ends(PIO_FAULT_FREE, PIO_NO_FRAME);
}

/* What the arena makes of a buffer that a receive delivered. */
static void delivered(int port, struct rte_mbuf *m)
{
	const uint32_t f = frame(m);
	const int one = f != PIO_NO_FRAME && m->nb_segs == 1 && m->data_len > 0;
	struct rte_mbuf *last = m;
	uint32_t n = 0;

	if (fault.reason)
		return;
	if (f == PIO_NO_FRAME) {
		ends(PIO_FAULT_ALIEN, f);
	} else if (has[f] != RX + port) {
		ends(PIO_FAULT_GAVE, f);
	} else if (one && odd_mbuf(m, 0)) {
		ends(odd_mbuf(m, 0), f);
	} else if (one && (m->data_off + m->data_len > BUFFER || m->pkt_len != m->data_len)) {
		ends(PIO_FAULT_LENGTH, f);
	} else if (one) {
		receiving.bytes += m->data_len;
		has[f] = CALLER;
		push(&receiving.delivered, f);
	} else {
		for (; last && n < m->nb_segs; last = last->next, n++) {
			if (frame(last) == PIO_NO_FRAME || has[frame(last)] != RX + port)
				ends(PIO_FAULT_GAVE, frame(last));
			else if (odd_mbuf(last, 1))
				ends(odd_mbuf(last, 1), frame(last));
			if (fault.reason)
				return;
		}
		if (last || n < m->nb_segs) {
			ends(PIO_FAULT_SEGS, f);
			return;
		}
		receiving.dropped++;
		for (; m; m = last) {
			last = m->next;
			to_pool(frame(m));
		}
	}
}

static uint16_t card_rx(void *queue, struct rte_mbuf **m, uint16_t n)
{
	const int port = (int)(uintptr_t)queue - 1;
	enum rx_trick trick = receiving.trick;
	uint32_t k = 0, f, more = 0;

	if (n != rx[port].burst)
		wrong("the driver was asked for %u packets, and it should be %u", n, rx[port].burst);
	receiving.asked++;
	receiving.after += fault.reason != 0;
	receiving.trick = RX_FINE;
	for (; k < n && receiving.packets > 0 && ring[port].n > 0; k++, receiving.packets--) {
		f = shift(&ring[port]);
		m[k] = mbuf(f);
		m[k]->data_len = m[k]->pkt_len = LENGTH + k;
		m[k]->ol_flags = 0;
		if (has[f] != RX + port)
			trick = RX_FINE; /* it has no business with this one any more, so it must not write to it either */
	}
	struct rte_mbuf *last = k > 0 ? m[k - 1] : NULL;

	switch (trick) {
	case RX_FINE:
	case RX_COUNTS_WRONG:
		break;
	case RX_FREES_ITS_RING:
		if (ring[port].n > 0) {
			unknowable = 1;
			give(port, RECEIVING, ring[port].f[0]);
		}
		break;
	case RX_FREES_AGAIN:
		if (freed[port] != PIO_NO_FRAME) {
			unknowable = 1;
			give(port, RECEIVING, freed[port]);
		}
		break;
	case RX_GIVES_FREE:
		if (stack.n > 0 && k < n) {
			unknowable = 1; /* if its own refill takes this one first */
			m[k++] = mbuf(stack.f[stack.n - 1]);
		}
		break;
	case RX_GIVES_OTHER_PORTS:
		if (ring[!port].n > 0 && k < n)
			m[k++] = mbuf(ring[!port].f[0]);
		break;
	case RX_GIVES_TWICE:
		if (last && k < n)
			m[k++] = last;
		break;
	case RX_GIVES_CALLERS:
		if (mine.n > 0 && k < n)
			m[k++] = mbuf(mine.f[0]);
		break;
	case RX_GIVES_SENT:
		if (sent[port][0].n > 0 && k < n)
			m[k++] = mbuf(sent[port][0].f[0]);
		break;
	case RX_GIVES_ALIEN:
		if (k < n)
			m[k++] = (void *)((char *)mbuf(0) + 64);
		break;
	case RX_LOSES:
		if (ring[port].n > 0)
			ring[port].n--;
		break;
	case RX_TAKES_TOO_MANY:
		takes(port, RECEIVING, depth + ahead + 1 - RTE_MIN(count(RX + port), depth + ahead));
		break;
	case RX_CHAIN:
	case RX_CHAIN_LIES:
		if (last && ring[port].n > 0 && has[ring[port].f[0]] == RX + port) {
			last->nb_segs = trick == RX_CHAIN ? 2 : 3;
			last->next = mbuf(shift(&ring[port]));
		}
		break;
	case RX_SHARED:
		if (last)
			rte_mbuf_refcnt_set(last, 2);
		break;
	case RX_EMPTY:
		if (last)
			last->data_len = 0;
		break;
	case RX_ALL_EMPTY:
		for (uint32_t i = 0; i < k; i++)
			m[i]->data_len = 0;
		break;
	case RX_LINK:
		if (last && ring[port].n > 0)
			last->next = mbuf(ring[port].f[0]);
		break;
	case RX_OTHER_BUFFER:
		if (last)
			last->buf_addr = (char *)last->buf_addr + 64;
		break;
	case RX_FREES_SHARED:
		if (ring[port].n > 0) {
			rte_mbuf_refcnt_set(mbuf(ring[port].f[0]), 2);
			give(port, RECEIVING, shift(&ring[port]));
		}
		break;
	case RX_LACKS_AND_FREES:
		if (ring[port].n > 0 && !takes(port, RECEIVING, stack.n + 1))
			give(port, RECEIVING, ring[port].f[0]);
		break;
	case RX_LONGER:
		if (last)
			last->pkt_len++;
		break;
	case RX_EXTERNAL:
		if (last)
			last->ol_flags = RTE_MBUF_F_EXTERNAL;
		break;
	case RX_TOO_LONG:
		if (last)
			last->data_len = last->pkt_len = BUFFER;
		break;
	case RX_OTHER_POOL:
		if (last)
			last->pool = NULL;
		break;
	case RX_CALLS_BACK: {
		struct pio_arena_tx q = tx[port][0];

		ends(PIO_FAULT_BUSY, PIO_NO_FRAME);
		if (!pio_arena_send(&q, &f, 0).fault)
			wrong("a call within a call");
		break;
	}
	case RX_THREAD:
		on_another_thread(last ? last : mbuf(0));
		break;
	}
	for (uint32_t i = 0; i < receiving.refill && ring[port].n < depth && takes(port, RECEIVING, 1); i++)
		;
	if (trick == RX_COUNTS_WRONG) {
		ends(PIO_FAULT_COUNT, PIO_NO_FRAME);
		more = n + 1 - k;
	}
	for (uint32_t i = 0; i < k; i++)
		delivered(port, m[i]);
	if (late == LATE_RECEIVE && !fault.reason)
		late = NOW;
	return (uint16_t)(k + more);
}

enum tx_trick {
	TX_FINE, TX_FREES_REFUSED, TX_FREES_REFUSED_AND_REFILLS, TX_SWAPS_REFUSED, TX_REORDERS_REFUSED, TX_FREES_OTHER_PORTS,
	TX_FREES_TOO_EARLY, TX_FREES_AGAIN, TX_FREES_RECEIVE_RING, TX_FREES_CALLERS, TX_FREES_TWICE_AT_ONCE, TX_FREES_ALIEN,
	TX_COUNTS_WRONG, TX_THREAD, TX_KEEPS_REFUSED, TX_FREES_SHARED, TX_LEAVES_LINK
};

static struct {
	enum tx_trick trick;
	uint32_t room, done; /* how many it takes, and frees before */
	int all;             /* it frees from all send queues of the port */
	const uint32_t *asked;
	uint32_t n;
} sending;

static uint16_t card_tx(void *queue, struct rte_mbuf **m, uint16_t n)
{
	const int id = (int)(uintptr_t)queue - 1, port = id / SENDS, q = id % SENDS;
	const enum tx_trick trick = sending.trick;
	struct list *mine_now = &sent[port][q];
	uint32_t k;

	if (fault.reason)
		wrong("a driver was asked to send for an arena that has ended");
	if (n != sending.n)
		wrong("the driver was given %u packets, and there are %u", n, sending.n);
	for (uint32_t i = 0; i < n; i++)
		if (m[i] != mbuf(sending.asked[i]) || m[i]->data_off != OFFSET || m[i]->data_len != LENGTH ||
		    m[i]->pkt_len != LENGTH || m[i]->ol_flags)
			wrong("the driver was given another packet as number %u", i);
	for (int s = sending.all ? 0 : q; s < (sending.all ? SENDS : q + 1); s++)
		for (uint32_t i = 0; i < sending.done && sent[port][s].n > 0; i++) {
			freed[port] = shift(&sent[port][s]);
			give(port, SENDING, freed[port]);
		}
	switch (trick) {
	case TX_FREES_OTHER_PORTS:
		if (sent[!port][0].n > 0)
			give(port, SENDING, sent[!port][0].f[0]);
		break;
	case TX_FREES_AGAIN:
		if (freed[port] != PIO_NO_FRAME) {
			unknowable = 1;
			give(port, SENDING, freed[port]);
		}
		break;
	case TX_FREES_RECEIVE_RING:
		if (ring[port].n > 0)
			give(port, SENDING, ring[port].f[0]);
		break;
	case TX_FREES_CALLERS:
		if (mine.n > 0) {
			unknowable = 1; /* if it is in this batch */
			give(port, SENDING, mine.f[0]);
		}
		break;
	case TX_FREES_ALIEN: {
		struct rte_mbuf *alien = mbuf(frames);

		gives(port, SENDING, &alien, 1);
		break;
	}
	default:
		break;
	}
	for (k = 0; k < n && k < sending.room && mine_now->n < depth; k++)
		push(mine_now, sending.asked[k]);
	if (trick == TX_FREES_TOO_EARLY && mine_now->n > 0) {
		unknowable = 1;
		freed[port] = mine_now->f[mine_now->n - 1];
		give(port, SENDING, freed[port]);
	}
	if (trick == TX_FREES_TWICE_AT_ONCE && mine_now->n > 0) {
		struct rte_mbuf *twice[2] = { mbuf(mine_now->f[0]), mbuf(mine_now->f[0]) };

		gives(port, SENDING, twice, 2);
	}
	if (k < n && trick == TX_FREES_REFUSED)
		give(port, SENDING, sending.asked[n - 1]);
	if (k < n && trick == TX_FREES_REFUSED_AND_REFILLS) {
		give(port, SENDING, sending.asked[k]);
		takes(port, SENDING, 1);
	}
	if (k < n && trick == TX_SWAPS_REFUSED)
		m[k] = mbuf((sending.asked[k] + 1) % frames);
	if (k + 1 < n && trick == TX_REORDERS_REFUSED)
		RTE_SWAP(m[k], m[k + 1]);
	if (k < n && trick == TX_KEEPS_REFUSED)
		rte_mbuf_refcnt_set(m[n - 1], 2);
	if (trick == TX_FREES_SHARED && mine_now->n > 0) {
		rte_mbuf_refcnt_set(mbuf(mine_now->f[0]), 2);
		give(port, SENDING, shift(mine_now));
	}
	if (trick == TX_LEAVES_LINK && mine_now->n > 0) {
		mbuf(mine_now->f[0])->next = mbuf(mine_now->f[0]);
		give(port, SENDING, shift(mine_now));
	}
	if (trick == TX_THREAD)
		on_another_thread(mbuf(0));
	if (trick == TX_COUNTS_WRONG)
		ends(PIO_FAULT_COUNT, PIO_NO_FRAME);
	/* What it did not take is the caller's again, also after a fault, up to the first that is wrong. */
	for (uint32_t i = k; i < n && trick != TX_COUNTS_WRONG; i++) {
		const uint32_t f = sending.asked[i];
		const uint32_t why = m[i] != mbuf(f) || has[f] != TX + id ? PIO_FAULT_REFUSED : odd_mbuf(m[i], 0);

		if (why) {
			ends(why, f);
			break;
		}
		has[f] = CALLER;
	}
	return trick == TX_COUNTS_WRONG ? n + 1 : (uint16_t)k;
}

/* --------------------------------------------------------------- comparing */

/* The fault that a call returned. */
static void returned(uint64_t w)
{
	calls++;
	if (!fault.reason) {
		if (w)
			wrong("fault %u of frame %u, and nobody did anything wrong", PIO_FAULT_REASON(w), PIO_FAULT_FRAME(w));
		return;
	}
	if (!w)
		wrong("no fault, and it should be %u", fault.reason);
	if (!fault.seen) {
		fault.seen = w;
		seen[PIO_FAULT_REASON(w)]++;
		if (PIO_FAULT_REASON(w) != fault.reason || PIO_FAULT_FRAME(w) != fault.frame || PIO_FAULT_OWNER(w) != fault.owner)
			wrong("fault %u of frame %u, which %u has, and it should be %u of %u, which %u has", PIO_FAULT_REASON(w),
			      PIO_FAULT_FRAME(w), PIO_FAULT_OWNER(w), fault.reason, fault.frame, fault.owner);
	}
	if (w != fault.seen)
		wrong("the fault has changed");
}

/* What a call returned. */
static void result(struct pio_arena_result r)
{
	returned(r.fault);
	if (r.fault && (r.n || r.bad || r.bytes))
		wrong("a fault, and %u frames, %lu bytes and %u is bad", r.n, r.bytes, r.bad);
}

/* A card may only have what the model says it has. */
static void in_card(const struct list *l, int who)
{
	for (uint32_t i = 0; i < l->n; i++)
		if (has[l->f[i]] != who && !unknowable && !fault.reason)
			wrong("two have frame %u, and nobody said so", l->f[i]);
}

static void compare(void)
{
	if (a->held || hold.n)
		wrong("the arena is still held");
	if (fault.reason) {
		if (!fault.compared)
			memcpy(fault.packet, a->packet, sizeof(fault.packet));
		fault.compared = 1;
		if (memcmp(a->packet, fault.packet, sizeof(fault.packet)) != 0)
			wrong("an arena that has ended has written an entry");
	}
	for (uint32_t f = 0; f < frames; f++)
		if (a->owner[f] != number_of(has[f]))
			wrong("frame %u is %u's, and it should be %u's", f, a->owner[f], number_of(has[f]));
	if (a->level != stack.n || memcmp(a->stack, stack.f, stack.n * sizeof(*stack.f)) != 0)
		wrong("%u frames on the stack, and it should be %u, or not these", a->level, stack.n);
	for (int p = 0; p < PORTS; p++) {
		if (pio_arena_out(a, rx[p].owner) != count(RX + p))
			wrong("port %d's receive queue has another number of frames", p);
		in_card(&ring[p], RX + p);
		for (int q = 0; q < SENDS; q++) {
			if (pio_arena_out(a, tx[p][q].owner) != count(TX + p * SENDS + q))
				wrong("port %d's send queue %d has another number of frames", p, q);
			in_card(&sent[p][q], TX + p * SENDS + q);
		}
	}
	if (!fault.reason && pio_arena_audit(a) != 0)
		wrong("the audit finds something");
}

/* --------------------------------------------------------------- the caller */

static void fresh(uint32_t f) { a->packet[f] = (struct pio_packet){ .offset = OFFSET, .length = LENGTH }; }

static void keeps_its_own(void)
{
	uint32_t k = 0;

	for (uint32_t i = 0; i < mine.n; i++)
		if (has[mine.f[i]] == CALLER)
			mine.f[k++] = mine.f[i];
	mine.n = k;
}

static void receive(int port, uint32_t packets, uint32_t refill, enum rx_trick trick, uint32_t most)
{
	uint32_t got[FRAMES], n;
	struct pio_arena_result r;
	const uint64_t dropped = rx[port].dropped;
	const uint32_t there = RTE_MIN(packets, ring[port].n);

	receiving.packets = packets;
	receiving.refill = refill;
	receiving.trick = trick;
	receiving.lacked = receiving.delivered.n = receiving.dropped = receiving.after = receiving.asked = 0;
	receiving.bytes = 0;
	r = pio_arena_receive(&rx[port], got, most);
	n = r.n;
	result(r);
	/* It goes on after a burst that lacks three packets at most, and only with room for a whole one. */
	if (receiving.asked && (receiving.asked - 1) * (rx[port].burst - 3u) + rx[port].burst > most)
		wrong("with room for %u the driver was asked %u times", most, receiving.asked);
	if (fault.reason) {
		if (receiving.after)
			wrong("the driver was asked again after a fault");
		return;
	}
	if (n > most || n != receiving.delivered.n || memcmp(got, receiving.delivered.f, n * sizeof(*got)) != 0)
		wrong("received %u packets, and it should be %u, or not these", n, receiving.delivered.n);
	if (r.bytes != receiving.bytes || r.bad)
		wrong("%lu bytes, and it should be %lu", r.bytes, receiving.bytes);
	if (rx[port].dropped - dropped != receiving.dropped)
		wrong("%lu dropped, and it should be %u", rx[port].dropped - dropped, receiving.dropped);
	if (there > 0 && most >= rx[port].burst && n + receiving.dropped == 0)
		wrong("%u packets are there, and none came", there);
	for (uint32_t i = 0; i < n; i++) {
		if (a->packet[got[i]].offset != RTE_PKTMBUF_HEADROOM || a->packet[got[i]].length < LENGTH)
			wrong("the entry of frame %u is wrong", got[i]);
		fresh(got[i]);
		push(&mine, got[i]);
	}
}

static void transmit(int port, int q, const uint32_t *f, uint32_t n, uint32_t done, uint32_t room, enum tx_trick trick)
{
	uint32_t asked[FRAMES + 1], first = 0, bad = 0, claimed = 0;
	struct pio_arena_result r;

	memcpy(asked, f, n * sizeof(*f));
	sending.asked = asked;
	sending.n = RTE_MIN(n, (uint32_t)PIO_ARENA_BATCH);
	sending.done = done;
	sending.all = done > 2;
	sending.room = room;
	sending.trick = trick;
	for (uint32_t i = 0; i < sending.n && !fault.reason && !bad; i++) {
		if (asked[i] >= frames || has[asked[i]] != CALLER)
			ends(PIO_FAULT_SENT, asked[i]);
		else if (a->packet[asked[i]].length != LENGTH) /* such a one cannot be sent */
			bad = i + 1;
		else
			has[asked[i]] = TX + port * SENDS + q, claimed++;
	}
	for (uint32_t i = 0; i < sending.n && (fault.reason || bad); i++) /* then none of them is sent */
		if (asked[i] < frames && has[asked[i]] == TX + port * SENDS + q && i < claimed)
			has[asked[i]] = CALLER;
	const int was = fault.reason != 0;

	r = pio_arena_send(&tx[port][q], asked, n);
	/* If it ended while the packets were made ready, the driver was not asked, and they are the caller's. */
	for (uint32_t i = 0; !was && fault.reason == PIO_FAULT_RETIRED && i < claimed; i++)
		has[asked[i]] = CALLER;
	result(r);
	if (fault.reason)
		return;
	/* The card has taken those that are not the caller's again. */
	while (!bad && first < sending.n && has[asked[first]] != CALLER)
		first++;
	if (r.n != first || r.bad != bad || r.bytes != (uint64_t)r.n * LENGTH)
		wrong("sent %u packets of %lu bytes and %u is bad, and it should be %u, and %u", r.n, r.bytes, r.bad, first, bad);
	keeps_its_own();
}

static void alloc(uint32_t n)
{
	uint32_t got[FRAMES * 2];
	const struct pio_arena_result r = pio_arena_alloc(a, got, n);
	const uint32_t k = r.n;

	result(r);
	if (!fault.reason && k != RTE_MIN(n, stack.n))
		wrong("%u frames for the caller, who asked for %u, and %u are free", k, n, stack.n);
	for (uint32_t i = 0; i < k; i++) {
		if (stack.f[--stack.n] != got[i])
			wrong("the caller got frame %u, and it was not the next one", got[i]);
		if (a->packet[got[i]].length != 0)
			wrong("the caller's new frame %u has a packet", got[i]);
		has[got[i]] = CALLER;
		fresh(got[i]);
		push(&mine, got[i]);
	}
}

static void release(const uint32_t *f, uint32_t n)
{
	uint32_t given[FRAMES];

	memcpy(given, f, n * sizeof(*f));
	for (uint32_t i = 0; i < n && !fault.reason; i++) {
		if (given[i] >= frames || has[given[i]] != CALLER)
			ends(PIO_FAULT_FREED, given[i]);
		else
			has[given[i]] = POOL;
		if (fault.reason) /* and then none is freed */
			while (i-- > 0)
				has[given[i]] = CALLER;
	}
	for (uint32_t i = 0; i < n && !fault.reason; i++)
		push(&stack, given[i]);
	returned(pio_arena_release(a, given, n));
	keeps_its_own();
}

static void recover(const uint32_t *f, uint32_t n)
{
	uint32_t kept[FRAMES], back = 0;
	struct pio_arena_result r;

	memcpy(kept, f, n * sizeof(*f));
	/* Those it keeps are nobody's for a moment, so that one that is named twice is found. */
	for (uint32_t i = 0; i < n && !fault.reason; i++) {
		if (kept[i] < frames && has[kept[i]] == CALLER) {
			has[kept[i]] = NOBODY;
			continue;
		}
		for (uint32_t k = 0; k < i; k++)
			has[kept[k]] = CALLER;
		ends(PIO_FAULT_KEPT, kept[i]);
	}
	for (uint32_t i = 0; i < frames && !fault.reason; i++)
		if (has[i] == CALLER) {
			to_pool(i);
			back++;
		}
	for (uint32_t i = 0; i < n && !fault.reason; i++)
		has[kept[i]] = CALLER;
	r = pio_arena_recover(a, kept, n);
	result(r);
	if (!fault.reason && r.n != back)
		wrong("%u frames recovered, and it should be %u", r.n, back);
	keeps_its_own();
}

/* --------------------------------------------------------------- sequences */

static void begins(uint32_t n, uint32_t d, uint32_t more)
{
	uint32_t *const s = a->stack;
	uint8_t *const o = a->owner;
	struct pio_packet *const p = a->packet;

	memset(a, 0, sizeof(*a));
	*a = (struct pio_arena){ .stack = s, .owner = o, .packet = p, .frames = n, .level = n, .stride = STRIDE,
		.first = (uintptr_t)mem + PIO_OBJ_HEADER, .inv = UINT64_MAX / STRIDE + 1, .buffer = BUFFER, .mp = &pool };
	pool.pool_config = a;
	frames = n;
	depth = d;
	ahead = more;
	stack.n = mine.n = 0;
	steps = 0;
	unknowable = 0;
	memset(&fault, 0, sizeof(fault));
	for (uint32_t f = 0; f < n; f++) {
		struct rte_mbuf *m = mbuf(f);

		a->stack[f] = f;
		a->owner[f] = PIO_OWNER_POOL;
		to_pool(f);
		m->pool = &pool;
		m->nb_segs = 1;
		m->next = NULL;
		m->ol_flags = 0;
		m->buf_addr = m + 1;
		rte_mbuf_refcnt_set(m, 1);
	}
	for (int port = 0; port < PORTS; port++) {
		uint8_t r, t[SENDS];
		const int place = pio_arena_book(a, port, depth + ahead, SENDS, depth, &r, t);

		if (place != port)
			wrong("port %d has place %d", port, place);
		freed[port] = PIO_NO_FRAME;
		ring[port].n = 0;
		rx[port] = (struct pio_arena_rx){ .a = a, .place = place, .port = port, .owner = r,
						 .burst = port == 0 ? PIO_ARENA_BURST : PIO_ARENA_BURST / 2 };
		for (int q = 0; q < SENDS; q++) {
			sent[port][q].n = 0;
			tx[port][q] = (struct pio_arena_tx){ .a = a, .place = place, .port = port, .queue = q, .owner = t[q],
							 .longest = UINT16_MAX };
		}
	}
	for (int port = 0; port < PORTS; port++) {
		pio_hold_begin(&(struct pio_arena *){ a }, &rx[port].place, 1, PIO_DOING_START, port);
		while (ring[port].n < depth)
			takes(port, OTHER, 1);
		returned(pio_hold_end());
	}
	compare();
}

/* Both ports close, and one of them may forget a buffer. Then the memory may go if every frame is there. */
static void finishes(int forgets)
{
	uint64_t w;
	uint32_t kept = 0;

	steps++;
	path[(steps - 1) % RTE_DIM(path)] = "the end";
	release(mine.f, mine.n);
	for (int port = 0; port < PORTS; port++) {
		const uint32_t was = fault.reason;

		if (pio_hold_begin(&(struct pio_arena *){ a }, &rx[port].place, 1, PIO_DOING_STOP, port) != 0)
			wrong("a port cannot be closed");
		if (forgets == port + 1 && ring[port].n > 0)
			ring[port].n--;
		for (uint32_t i = 0; i < ring[port].n; i++)
			give(port, OTHER, ring[port].f[i]);
		for (int q = 0; q < SENDS; q++)
			for (uint32_t i = 0; i < sent[port][q].n; i++)
				give(port, OTHER, sent[port][q].f[i]);
		returned(pio_hold_end());
		if (was)
			compare();
		for (uint32_t f = 0; f < frames; f++)
			if (has[f] == RX + port || (has[f] >= TX && (has[f] - TX) / SENDS == port))
				ends(PIO_FAULT_MISSING, f);
		returned(pio_arena_unbook(a, rx[port].place));
	}
	w = pio_arena_fault(a);
	returned(w ? w : pio_arena_check(a, &kept));
	if (!fault.reason && (kept != 0 || count(POOL) != frames))
		wrong("the memory would go, and not every frame is there");
	sequences++;
}

/* The steps that are no trick come first, HONEST of them. */
#define HONEST 14
#define SENDER  (HONEST + 26) /* the first trick of a send, after those of a receive */
#define MISTAKE (SENDER + 16) /* the first of the others */
#define STEPS   (MISTAKE + 21)

static void step(uint32_t i)
{
	static const char *const honest[HONEST] = { "p0 receives one", "p1 receives one", "p0 receives all, no refill", "p0 receives without room",
		"p0q0 sends two", "p0q0 frees one, takes one of two", "p1q0 sends two", "p1q1 sends one, both queues free", "p0q1 refuses two",
		"alloc one", "alloc all", "release one", "release all", "recover, one is kept" };
	const uint32_t two = RTE_MIN(mine.n, 2u), one = RTE_MIN(mine.n, 1u);
	uint32_t f[2] = { frames, frames }, n = 0;
	static char name[STEPS][32];

	if (!name[i][0])
		snprintf(name[i], sizeof(name[i]), "%s %d", i < SENDER ? "receive trick" : i < MISTAKE ? "send trick" : "other",
			 (int)i - (i < SENDER ? HONEST - 1 : i < MISTAKE ? SENDER - 1 : MISTAKE));
	path[steps++ % RTE_DIM(path)] = i < HONEST ? honest[i] : name[i];
	switch (i) {
	case 0: receive(0, 1, depth, RX_FINE, 32); break;
	case 1: receive(1, 1, depth, RX_FINE, 32); break;
	case 2: receive(0, depth, 0, RX_FINE, FRAMES); break;
	case 3: receive(0, 1, depth, RX_FINE, PIO_ARENA_BURST - 1); break;
	case 4: transmit(0, 0, mine.f, two, 0, depth, TX_FINE); break;
	case 5: transmit(0, 0, mine.f, two, 1, 1, TX_FINE); break;
	case 6: transmit(1, 0, mine.f, two, 0, depth, TX_FINE); break;
	case 7: transmit(1, 1, mine.f, one, 3, depth, TX_FINE); break;
	case 8: transmit(0, 1, mine.f, two, 0, 0, TX_FINE); break;
	case 9: alloc(1); break;
	case 10: alloc(frames + 1); break;
	case 11: release(mine.f, one); break;
	case 12: release(mine.f, mine.n); break;
	case 13: recover(mine.f, one); break;
	}
	if (i >= HONEST && i < SENDER)
		receive(0, 1, depth, (enum rx_trick)(i - HONEST + 1), 2 * PIO_ARENA_BURST);
	if (i >= SENDER && i < MISTAKE)
		transmit(0, 0, mine.f, two, 0, 1, (enum tx_trick)(i - SENDER + 1));
	if (i < MISTAKE)
		goto done;
	i -= MISTAKE;
	/* A frame that is not the caller's: used twice, free, in a send ring, in a receive ring, none. Each is sent,
	 * released and kept. The last two are of the other port. */
	switch (i < 12 ? i / 3 : i) {
	case 0: if (mine.n > 0) { f[0] = f[1] = mine.f[0]; n = 2; } break;
	case 1: if (stack.n > 0) { f[0] = stack.f[0]; n = 1; } break;
	case 2: if (sent[0][0].n + ring[1].n > 0) { f[0] = sent[0][0].n ? sent[0][0].f[0] : ring[1].f[0]; n = 1; } break;
	case 3: if (mine.n > 0) f[n++] = mine.f[0]; f[n++] = frames; break;
	case 12: receive(1, 1, depth, RX_FREES_AGAIN, FRAMES); break;
	case 13: transmit(1, 0, mine.f, two, 0, depth, TX_FREES_TOO_EARLY); break;
	case 14:
	case 15:
		if (mine.n > 1 && !fault.reason) {
			a->packet[mine.f[1]].length = i == 14 ? 0 : BUFFER - OFFSET + 1;
			transmit(0, 0, mine.f, two, 0, depth, TX_FINE);
			if (!fault.reason)
				fresh(mine.f[1]);
		}
		break;
	}
	if (i >= 16) { /* The arena ends when the call has begun, but has not done anything yet. */
		ends(PIO_FAULT_RETIRED, PIO_NO_FRAME);
		retires = 1;
		compare();
	}
	switch (i) {
	case 16: receive(0, 1, depth, RX_FINE, 32); break;
	case 17: transmit(0, 0, mine.f, two, 0, depth, TX_FINE); break;
	case 18: alloc(1); break;
	case 19: release(mine.f, two); break;
	case 20: recover(mine.f, one); break;
	}
	retires = 0;
	if (i < 12 && n > 0) {
		if (i % 3 == 0)
			transmit(1, 0, f, n, 0, depth, TX_FINE);
		else if (i % 3 == 1)
			release(f, n);
		else
			recover(f, n);
	}
done:
	compare();
}

static uint32_t below(uint32_t n)
{
	static uint64_t s;

	if (n == 0) {
		s++;
		return 0;
	}
	s = s * 6364136223846793005ull + 1442695040888963407ull;
	return (uint32_t)(s >> 33) % n;
}

/* Many packets at once, which the short sequences do not have. */
static void busy(void)
{
	path[steps++ % RTE_DIM(path)] = "a big step";
	switch (below(4)) {
	case 0:
		late = below(30) ? NOT_LATE : LATE_RECEIVE;
		receive((int)below(2), below(100), below(100), below(4) ? RX_FINE : RX_ALL_EMPTY, 32 + below(200));
		break;
	case 1:
		late = below(30) ? NOT_LATE : LATE_SEND;
		transmit((int)below(2), (int)below(2), mine.f, below(mine.n + 1), below(8), below(300), TX_FINE);
		break;
	case 2: alloc(below(100)); break;
	case 3: release(mine.f, below(mine.n + 1)); break;
	}
	late = NOT_LATE;
	compare();
}

/* ------------------------------------------------------------ two things alone */

/* The frame of an address, against a division: for every stride, at each edge of a frame, and far outside. */
static void frames_start_where(void)
{
	for (uint64_t stride = 512 + 128; stride <= 65536 + 1024; stride += 64) {
		const struct pio_arena b = { .first = (1ull << 40) + 128, .inv = UINT64_MAX / stride + 1, .stride = (uint32_t)stride,
					     .frames = 1u << 24 };

		for (uint64_t i = 0; i < 400; i++) {
			const uint64_t f = i < 3 ? i : i < 6 ? b.frames + 2 - i : i < 200 ? below(b.frames) : (uint64_t)below(UINT32_MAX) << 30;
			const int64_t by[] = { 0, 1, 8, 64, (int64_t)stride / 2, (int64_t)stride - 64, (int64_t)stride - 1, -1 };

			for (uint32_t k = 0; k < RTE_DIM(by); k++) {
				const uint64_t off = f * stride + (uint64_t)by[k];
				const uint64_t is = frame_of(&b, (const void *)(uintptr_t)(b.first + off));
				const int in = off % stride == 0 && off / stride < b.frames;

				if (in ? is != off / stride : is < b.frames)
					wrong("%lu bytes from the first of frames %lu apart is frame %lu", off, stride, is);
			}
		}
	}
}

/* A driver takes more than a burst, and one of them is not free: the others go back, in their order. */
static void a_refill_goes_back(void)
{
	void *m[100];
	uint32_t f;

	begins(400, 70, RTE_DIM(m));
	f = a->stack[a->level - 71];
	a->owner[f] = 0;
	has[f] = NOBODY;
	pio_hold_begin(&(struct pio_arena *){ a }, &rx[0].place, 1, PIO_DOING_START, 0);
	if (pio_arena_dequeue(&pool, m, RTE_DIM(m)) == 0)
		wrong("the driver got a buffer that is not free");
	ends(PIO_FAULT_STACK, f);
	returned(pio_hold_end());
	compare();
}

int main(int argc, char **argv)
{
	static void *rxq[PORTS][1], *txq[PORTS][SENDS], *none[SENDS];
	const uint64_t n = argc > 2 ? strtoull(argv[2], NULL, 10) : 0;

	mem = aligned_alloc(RTE_CACHE_LINE_SIZE, (FRAMES + 1) * STRIDE);
	a->stack = calloc(FRAMES, sizeof(*a->stack));
	a->owner = calloc(FRAMES, 1);
	a->packet = calloc(FRAMES, sizeof(*a->packet));
	if (n == 0 || !mem || !a->stack || !a->owner || !a->packet)
		return 2;
	memset(mem, 0, (FRAMES + 1) * STRIDE);
	for (int p = 0; p < PORTS; p++) {
		struct rte_eth_fp_ops *ops = &rte_eth_fp_ops[p];

		rxq[p][0] = (void *)(uintptr_t)(p + 1);
		for (int q = 0; q < SENDS; q++)
			txq[p][q] = (void *)(uintptr_t)(p * SENDS + q + 1);
		ops->rx_pkt_burst = card_rx;
		ops->tx_pkt_burst = card_tx;
		ops->rxq.data = rxq[p];
		ops->txq.data = txq[p];
		ops->rxq.clbk = ops->txq.clbk = none;
	}
	frames_start_where();
	a_refill_goes_back();
	if (strcmp(argv[1], "all") == 0) {
		uint64_t all = 1;

		for (uint64_t i = 0; i < n; i++)
			all *= STEPS;
		for (uint64_t i = 0; i < all; i++) {
			begins(9, 2, 1);
			for (uint64_t k = all / STEPS, rest = i; k > 0; rest %= k, k /= STEPS)
				step((uint32_t)(rest / k));
			finishes(0);
		}
	} else {
		for (uint64_t seed = argc > 3 ? strtoull(argv[3], NULL, 10) : 1; seed > 0; seed--)
			below(0);
		for (uint64_t i = 0; i < n; i++) {
			const uint32_t size = below(3);

			if (size == 0)
				begins(9, 2, 1);
			else if (size == 1)
				begins(40, 6, 2);
			else
				begins(400, 70, 64);
			for (uint32_t left = 1 + below(120); left > 0; left--) {
				if (below(100) < 3)
					step(HONEST + below(STEPS - HONEST));
				else if (size == 2 && below(3) > 0)
					busy();
				else
					step(below(HONEST));
			}
			finishes(below(20) == 0 ? 1 + (int)below(2) : 0);
		}
	}
	printf("went through: %lu sequences, %lu calls. Faults:", sequences, calls);
	for (int i = 1; i < PIO_FAULTS; i++)
		if (seen[i])
			printf(" %d:%lu", i, seen[i]);
	printf("\n");
	return 0;
}
