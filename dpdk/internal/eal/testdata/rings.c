/* The two rings between C and the driver, each used by two threads at once, for
 * ThreadSanitizer. It follows which store a thread has seen, so it finds an index that is
 * read or written without acquire or release also on x86, where such a program works.
 *
 * TestTheRingsWithThreadSanitizer builds and runs this. The code under test is what the
 * queues run: the two files as they are. */
#include "../shim.c"
#include "../arena.c"
#include "../../burst/burst.c"

#include <pthread.h>
#include <sched.h>
#include <stdlib.h>

#define SIZE  16     /* of the ring, so that every place is used again and again */
#define MBUFS 64     /* more than there are places, so a wrong one shows */
#define COUNT 200000 /* addresses that go through */

static struct pio_pool p;
static struct rte_mempool *mp;
static struct rte_mbuf *mbufs;

static uint64_t nth(uint32_t i) { return (uint64_t)(uintptr_t)(mbufs + i % MBUFS); }

/* How many go in one batch, which is often as many as fit. */
static uint32_t batch(uint32_t turn) { return 1 + turn * 7 % SIZE; }

static void check(const uint64_t *got, uint32_t n, uint32_t first)
{
	for (uint32_t i = 0; i < n; i++)
		if (got[i] != nth(first + i)) {
			fprintf(stderr, "address %u is not the one that was put there\n", first + i);
			exit(3);
		}
}

/* The supply: the queue fills it and the driver takes from it. */
static void *supply_queue(void *arg)
{
	struct pio_rx_into r = { .supply = (uintptr_t)p.supply.buf, .index = (uintptr_t)&p.supply.head,
				 .returned = (uintptr_t)&p.returned.head, .mask = SIZE - 1 };
	uint64_t some[SIZE];

	for (uint32_t done = 0, turn = 0; done < COUNT; turn++) {
		uint32_t n = RTE_MIN(batch(turn), COUNT - done);

		for (uint32_t i = 0; i < n; i++)
			some[i] = nth(done + i);
		n = RTE_MIN(n, pio_rx_budget(&r, SIZE));
		pio_supply_put(&r, some, n);
		done += n;
		if (n == 0)
			sched_yield();
	}
	return arg;
}

static void *supply_driver(void *arg)
{
	uint64_t some[SIZE];

	for (uint32_t done = 0, turn = 0; done < COUNT; turn++) {
		uint32_t n = RTE_MIN(batch(turn), COUNT - done);

		if (pio_mp_dequeue(mp, (void **)some, n) != 0) {
			sched_yield();
			continue;
		}
		check(some, n, done);
		done += n;
	}
	return arg;
}

/* Anybody may ask how many buffers there are, at any time. */
static uint32_t over;

static void *supply_count(void *arg)
{
	while (!__atomic_load_n(&over, __ATOMIC_RELAXED))
		if (pio_mp_get_count(mp) > SIZE) {
			fprintf(stderr, "more buffers than there are places\n");
			exit(3);
		}
	return arg;
}

/* The returned ring: the driver frees into it and the queue takes from it. */
static void *returned_driver(void *arg)
{
	void *some[SIZE];

	for (uint32_t done = 0, turn = 0; done < COUNT; turn++) {
		uint32_t room = SIZE - (p.returned.tail - __atomic_load_n(&p.returned.head, __ATOMIC_ACQUIRE));
		uint32_t n = RTE_MIN(RTE_MIN(batch(turn), COUNT - done), room); /* more would end the queue */

		for (uint32_t i = 0; i < n; i++)
			some[i] = (void *)(uintptr_t)nth(done + i);
		if (pio_mp_enqueue(mp, some, n) != 0)
			exit(3);
		done += n;
		if (n == 0)
			sched_yield();
	}
	return arg;
}

static void *returned_queue(void *arg)
{
	struct pio_tx t = { .f = { .stride = sizeof(*mbufs) }, .returned = (uintptr_t)p.returned.buf,
			    .index = (uintptr_t)&p.returned.head,
			    .own = nth(0), .mask = SIZE - 1,
			    .starts = pio_starts_of(sizeof(*mbufs), MBUFS * sizeof(*mbufs)) };
	uint64_t some[SIZE];

	for (uint32_t done = 0, turn = 0; done < COUNT; turn++) {
		uint32_t n = RTE_MIN(batch(turn), COUNT - done);

		if (!pio_returned_take(&t, some, n)) {
			sched_yield();
			continue;
		}
		check(some, n, done);
		done += n;
	}
	return arg;
}

/* pio_tx_copy with a driver that finishes packets on another thread, newest first, while the
 * next burst is under way. It frees into places that were read a moment ago, and what
 * pio_tx_copy still reads after a burst must not be among them. The driver looks whether a
 * packet is still as it was sent: a frame that is used too early shows, too. */
#define DEPTH  (SIZE / 2)
#define STRIDE 1024
#define FRAMES (3 * DEPTH)

static uint8_t *region;
static struct rte_mbuf *wire[SIZE]; /* the driver's own ring */
static uint32_t wire_head, wire_tail;
static void *any[RTE_MAX_QUEUES_PER_PORT];

static uint32_t *packet(struct rte_mbuf *m)
{
	return (uint32_t *)((uint8_t *)(m + 1) + RTE_PKTMBUF_HEADROOM);
}

static uint16_t some_burst(void *q, struct rte_mbuf **pkts, uint16_t n)
{
	static uint32_t turn;
	uint32_t tail = wire_tail, room = SIZE - (tail - __atomic_load_n(&wire_head, __ATOMIC_ACQUIRE));
	uint32_t k = ++turn % 3 ? n : turn % (n + 1);

	(void)q;
	k = RTE_MIN(k, room);
	for (uint32_t i = 0; i < k; i++)
		wire[(tail + i) % SIZE] = pkts[i];
	__atomic_store_n(&wire_tail, tail + k, __ATOMIC_RELEASE);
	return k;
}

static void *copy_driver(void *arg)
{
	uint32_t head = wire_head, turn = 0;

	while (!__atomic_load_n(&over, __ATOMIC_RELAXED)) {
		uint32_t n = RTE_MIN(__atomic_load_n(&wire_tail, __ATOMIC_ACQUIRE) - head, batch(turn++));
		void *some[SIZE];

		if (n == 0) {
			sched_yield();
			continue;
		}
		for (uint32_t i = 0; i < n; i++) {
			struct rte_mbuf *m = wire[(head + i) % SIZE];

			if (*packet(m) != m->pkt_len * 7919) {
				fprintf(stderr, "a packet changed while it was being sent\n");
				exit(3);
			}
			m->port = 1; /* it is the driver's to write to */
			some[n - 1 - i] = m;
		}
		head += n;
		__atomic_store_n(&wire_head, head, __ATOMIC_RELEASE);
		pio_mp_enqueue(mp, some, n);
	}
	return arg;
}

static void *copy_queue(void *arg)
{
	struct pio_tx t = {
		.f = { .region = (uintptr_t)region, .region_len = FRAMES * STRIDE, .stride = STRIDE,
		       .buf_off = sizeof(struct rte_mbuf), .buf_len = STRIDE - sizeof(struct rte_mbuf) },
		.pool = (uintptr_t)mp, .port = RTE_MAX_ETHPORTS - 1, .most = UINT16_MAX,
		.returned = (uintptr_t)p.returned.buf, .index = (uintptr_t)&p.returned.head, .mask = SIZE - 1,
		.own = (uintptr_t)region, .starts = pio_starts_of(STRIDE, FRAMES * STRIDE),
	};
	struct pio_tx_count c = { 0 };
	uint64_t free[FRAMES], mbufs[DEPTH];
	uint32_t nfree = FRAMES, reused = 0;

	for (uint32_t i = 0; i < FRAMES; i++)
		free[i] = i * STRIDE;
	for (uint32_t turn = 0; c.packets < COUNT; turn++) {
		uint32_t freed = __atomic_load_n(&p.returned.tail, __ATOMIC_ACQUIRE) - p.returned.head;
		uint32_t n = 1 + turn % DEPTH, reuse, sent, mem[DEPTH][16];
		uint64_t frames[DEPTH];
		struct pio_desc from[DEPTH];

		n = RTE_MIN(n, 2 * DEPTH - (uint32_t)c.in_flight + freed);
		reuse = RTE_MIN(n, freed);
		for (; freed > reuse; freed--) { /* what Complete does */
			uint64_t va;

			if (!pio_returned_take(&t, &va, 1))
				exit(3);
			free[nfree++] = va - t.f.region;
			c.in_flight--;
		}
		n = RTE_MIN(n, reuse + nfree);
		if (n == 0) {
			sched_yield();
			continue;
		}
		for (uint32_t i = reuse; i < n; i++)
			frames[i - reuse] = free[--nfree];
		for (uint32_t i = 0; i < n; i++) {
			uint32_t len = 4 + (turn + i) % 60;

			from[i] = (struct pio_desc){ .addr = i * sizeof(mem[0]), .len = len };
			mem[i][0] = len * 7919;
		}
		sent = pio_tx_copy(&t, (uint8_t *)mem, sizeof(mem), from, reuse, frames, n, mbufs, &c);
		if (t.fault || t.valid != n) {
			fprintf(stderr, "a driver that did nothing wrong: fault %u, %u of %u\n", t.fault, t.valid, n);
			exit(3);
		}
		reused += reuse;
		for (uint32_t i = sent; i < n; i++)
			free[nfree++] = mbufs[i] - t.f.region;
	}
	__atomic_store_n(&over, 1, __ATOMIC_RELAXED);
	if (reused < COUNT / 4) {
		fprintf(stderr, "only %u frames were taken from the ring\n", reused);
		exit(3);
	}
	return arg;
}

static void copy(void)
{
	struct rte_eth_fp_ops *ops = &rte_eth_fp_ops[RTE_MAX_ETHPORTS - 1];
	pthread_t one, two;

	if (posix_memalign((void **)&region, STRIDE, FRAMES * STRIDE) != 0)
		exit(4);
	ops->txq.data = ops->txq.clbk = any;
	ops->tx_pkt_burst = some_burst;
	pthread_create(&one, NULL, copy_driver, NULL);
	pthread_create(&two, NULL, copy_queue, NULL);
	pthread_join(two, NULL);
	pthread_join(one, NULL);
}

/* One ring in each run: with both in use each would order what the other forgot. */
static void both(void *(*a)(void *), void *(*b)(void *))
{
	pthread_t one, two, three;

	pthread_create(&three, NULL, supply_count, NULL);
	pthread_create(&one, NULL, a, NULL);
	pthread_create(&two, NULL, b, NULL);
	pthread_join(one, NULL);
	pthread_join(two, NULL);
	__atomic_store_n(&over, 1, __ATOMIC_RELAXED);
	pthread_join(three, NULL);
}

int main(int argc, char **argv)
{
	p.supply.buf = calloc(SIZE, sizeof(uint64_t));
	p.returned.buf = calloc(SIZE, sizeof(uint64_t));
	p.supply.mask = p.returned.mask = SIZE - 1;
	/* The indices pass 2^32 on the way. */
	p.supply.head = p.supply.tail = p.returned.head = p.returned.tail = -(COUNT / 2);
	mp = calloc(1, sizeof(*mp));
	mp->pool_config = &p;
	if (posix_memalign((void **)&mbufs, sizeof(*mbufs), MBUFS * sizeof(*mbufs)) != 0)
		return 4;
	if (argc == 2 && strcmp(argv[1], "supply") == 0)
		both(supply_queue, supply_driver);
	else if (argc == 2 && strcmp(argv[1], "returned") == 0)
		both(returned_driver, returned_queue);
	else if (argc == 2 && strcmp(argv[1], "copy") == 0)
		copy();
	else
		return 5;
	printf("%u went through\n", COUNT);
	return 0;
}
