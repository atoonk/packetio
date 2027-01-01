/* An arena used by several threads, for ThreadSanitizer. TestTheRingsWithThreadSanitizer
 * builds and runs this, like rings.c. */
#include "../shim.c"
#include "../arena.c"

#include <pthread.h>
#include <sched.h>
#include <stdlib.h>

#define FRAMES 64
#define TURNS  20000
#define RX     PIO_OWNER_QUEUE /* the number of the one receive queue */

static struct pio_arena *a;
static struct rte_mempool *mp;
static struct rte_mbuf *mbufs;
static const uint32_t place;

static void die(const char *what)
{
	fprintf(stderr, "%s\n", what);
	exit(3);
}

/* What a driver does in one call: it takes some and gives them back. */
static void drive(uint32_t n)
{
	void *some[FRAMES];

	if (pio_arena_dequeue(mp, some, n) == 0)
		pio_arena_enqueue(mp, some, n);
}

/* Two threads hold the arena in turn. Who is next goes by a number that orders nothing, so all
 * that keeps the stack right between them is how the arena is taken and let go of. */
static uint32_t turn;

static void *in_turn(void *arg)
{
	const uint32_t me = arg != NULL;

	for (uint32_t i = 0; i < TURNS; i++) {
		while (__atomic_load_n(&turn, __ATOMIC_RELAXED) != me || __atomic_load_n(&a->held, __ATOMIC_RELAXED))
			sched_yield();
		if (pio_hold_begin(&a, &place, 1, PIO_DOING_TEST, me) != 0)
			die("it was let go of, and could not be had");
		drive(1 + i % FRAMES);
		if (pio_hold_end() != 0)
			die("a fault, and nobody did anything wrong");
		__atomic_store_n(&turn, !me, __ATOMIC_RELAXED);
	}
	return arg;
}

/* One thread works. Others do what they must not, all at once: one of them is the reason, all of
 * them read the same one, and nobody but the first thread has touched the stack. */
static uint32_t go;
static uint64_t seen[4];

static void *wrong(void *arg)
{
	const uintptr_t i = (uintptr_t)arg;
	void *one = mbufs;

	while (!__atomic_load_n(&go, __ATOMIC_RELAXED))
		;
	switch (i) {
	case 0: pio_arena_enqueue(mp, &one, 1); break;
	case 1: pio_arena_dequeue(mp, &one, 1); break;
	case 2: pio_arena_retire(a, 5); break;
	default: pio_arena_level(mp->pool_config); pio_arena_enqueue(mp, &one, 1);
	}
	seen[i] = pio_arena_fault(a);
	return NULL;
}

static void *right(void *arg)
{
	int more = 0;

	/* On until it is told: at the end of the call that was under way, at the latest. */
	for (uint32_t i = 0; more < 2; i++) {
		const uint64_t before = pio_arena_fault(a);
		uint64_t after;

		if (i == 100)
			__atomic_store_n(&go, 1, __ATOMIC_RELAXED);
		if (pio_hold_begin(&a, &place, 1, PIO_DOING_TEST, 1) != 0)
			die("another thread took it, or let go of it");
		drive(1 + i % FRAMES);
		after = pio_hold_end();
		if (before && after != before)
			die("the reason has changed");
		more += after != 0;
	}
	return arg;
}

/* Two workers of one card, each with the queues it has there and an arena of its own. They work at the same
 * time and share nothing. */
#define WORKERS 2
#define DEPTH   64
#define ROOM    (sizeof(struct rte_mbuf) + 256)

static struct worker {
	struct pio_arena a;
	struct rte_mempool pool;
	struct pio_arena_rx rx;
	struct pio_arena_tx tx;
	void *in[DEPTH], *out[DEPTH];
	uint32_t nin, nout;
} *workers;

static uint16_t worker_rx(void *q, struct rte_mbuf **m, uint16_t n)
{
	struct worker *w = q;

	n = RTE_MIN(n, w->nin);
	for (uint16_t i = 0; i < n; i++) {
		m[i] = w->in[--w->nin];
		m[i]->data_len = m[i]->pkt_len = 60;
	}
	while (w->nin < DEPTH && pio_arena_dequeue(&w->pool, &w->in[w->nin], 1) == 0)
		w->nin++;
	return n;
}

static uint16_t worker_tx(void *q, struct rte_mbuf **m, uint16_t n)
{
	struct worker *w = q;

	pio_arena_enqueue(&w->pool, w->out, w->nout);
	n = RTE_MIN(n, DEPTH / 2);
	memcpy(w->out, m, n * sizeof(*m));
	w->nout = n;
	return n;
}

static void *work(void *arg)
{
	struct worker *w = arg;
	uint32_t frames[DEPTH * 2];
	uint64_t sent = 0;

	for (uint32_t i = 0; i < TURNS; i++) {
		const struct pio_arena_result in = pio_arena_receive(&w->rx, frames, DEPTH * 2);
		const struct pio_arena_result out = pio_arena_send(&w->tx, frames, in.n);

		sent += out.n;
		if (in.fault || out.fault || out.bad || pio_arena_release(&w->a, frames + out.n, in.n - out.n))
			die("a worker has a fault, and nobody did anything wrong");
	}
	if (sent == 0 || pio_arena_audit(&w->a) != 0)
		die("a worker lost a frame, or sent none");
	return arg;
}

static void two_workers(void)
{
	static void *rxq[WORKERS], *txq[WORKERS], *none[WORKERS];
	pthread_t t[WORKERS];

	workers = aligned_alloc(RTE_CACHE_LINE_SIZE, RTE_ALIGN(sizeof(*workers) * WORKERS, RTE_CACHE_LINE_SIZE));
	memset(workers, 0, sizeof(*workers) * WORKERS);
	for (int i = 0; i < WORKERS; i++) {
		struct worker *w = &workers[i];
		const uint32_t n = DEPTH * 4;
		char *mem = aligned_alloc(RTE_CACHE_LINE_SIZE, n * ROOM);

		memset(mem, 0, n * ROOM);
		w->a.frames = w->a.level = n;
		w->a.first = (uintptr_t)mem + PIO_OBJ_HEADER;
		w->a.stride = ROOM;
		w->a.inv = UINT64_MAX / ROOM + 1;
		w->a.buffer = 256 - PIO_OBJ_HEADER;
		w->a.mp = &w->pool;
		w->pool.pool_config = &w->a;
		w->a.at[0].rx = RX;
		w->a.queue[RX].used = w->a.queue[RX + 1].used = 1;
		w->a.queue[RX].most = w->a.queue[RX + 1].most = DEPTH * 2;
		w->a.stack = calloc(n, sizeof(*w->a.stack));
		w->a.owner = calloc(n, 1);
		w->a.packet = calloc(n, sizeof(*w->a.packet));
		for (uint32_t f = 0; f < n; f++) {
			struct rte_mbuf *m = mbuf_of(&w->a, f);

			w->a.stack[f] = f;
			w->a.owner[f] = PIO_OWNER_POOL;
			m->pool = &w->pool;
			m->nb_segs = 1;
			m->buf_addr = m + 1;
			rte_mbuf_refcnt_set(m, 1);
		}
		w->rx = (struct pio_arena_rx){ .a = &w->a, .queue = i, .owner = RX, .burst = PIO_ARENA_BURST };
		w->tx = (struct pio_arena_tx){ .a = &w->a, .queue = i, .owner = RX + 1, .longest = UINT16_MAX };
		rxq[i] = txq[i] = w;
	}
	rte_eth_fp_ops[0].rx_pkt_burst = worker_rx;
	rte_eth_fp_ops[0].tx_pkt_burst = worker_tx;
	rte_eth_fp_ops[0].rxq.data = rxq;
	rte_eth_fp_ops[0].txq.data = txq;
	rte_eth_fp_ops[0].rxq.clbk = rte_eth_fp_ops[0].txq.clbk = none;
	for (int i = 0; i < WORKERS; i++)
		pthread_create(&t[i], NULL, work, &workers[i]);
	for (int i = 0; i < WORKERS; i++)
		pthread_join(t[i], NULL);
}

int main(int argc, char **argv)
{
	static struct rte_mempool pool;
	pthread_t t[5];
	int n = 2;

	alarm(60); /* an arena that nobody lets go of would be waited for for ever */
	if (strcmp(argv[argc - 1], "workers") == 0) {
		two_workers();
		printf("went through\n");
		return 0;
	}
	mp = &pool;
	mbufs = calloc(FRAMES, sizeof(*mbufs));
	a = aligned_alloc(RTE_CACHE_LINE_SIZE, sizeof(*a));
	if (!mbufs || !a)
		return 4;
	for (int round = 0; round < (strcmp(argv[argc - 1], "turns") == 0 ? 1 : 300); round++) {
		memset(a, 0, sizeof(*a));
		a->frames = a->level = FRAMES;
		a->first = (uintptr_t)mbufs;
		a->stride = sizeof(*mbufs);
		a->inv = UINT64_MAX / a->stride + 1;
		a->at[0].rx = RX;
		a->queue[RX].most = FRAMES;
		a->stack = calloc(FRAMES, sizeof(*a->stack));
		a->owner = calloc(FRAMES, 1);
		for (uint32_t i = 0; i < FRAMES; i++) {
			a->stack[i] = i;
			a->owner[i] = PIO_OWNER_POOL;
			mbufs[i].pool = mp;
			mbufs[i].nb_segs = 1;
			mbufs[i].buf_addr = &mbufs[i] + 1;
			rte_mbuf_refcnt_set(&mbufs[i], 1);
		}
		a->mp = mp;
		pool.pool_config = a;
		go = 0;
		if (strcmp(argv[argc - 1], "turns") == 0) {
			pthread_create(&t[0], NULL, in_turn, NULL);
			pthread_create(&t[1], NULL, in_turn, a);
		} else {
			n = 5;
			for (uintptr_t i = 0; i < 4; i++)
				pthread_create(&t[i], NULL, wrong, (void *)i);
			pthread_create(&t[4], NULL, right, NULL);
		}
		for (int i = 0; i < n; i++)
			pthread_join(t[i], NULL);
		if (n == 5)
			for (int i = 0; i < 4; i++)
				if (seen[i] != a->fault || PIO_FAULT_REASON(seen[i]) == 0)
					die("not one reason");
		if (a->level + a->queue[RX].out != FRAMES)
			die("frames are missing");
		free(a->stack);
		free(a->owner);
	}
	printf("went through\n");
	return 0;
}
