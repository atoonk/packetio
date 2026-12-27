/* The two rings between C and the driver, each used by two threads at once, for
 * ThreadSanitizer. It follows which store a thread has seen, so it finds an index that is
 * read or written without acquire or release also on x86, where such a program works.
 *
 * TestTheRingsWithThreadSanitizer builds and runs this. The code under test is what the
 * queues run: the two files as they are. */
#include "../shim.c"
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
	struct pio_rx_into r = { .supply = (uintptr_t)p.supply.buf, .head = (uintptr_t)&p.supply.head,
				 .tail = (uintptr_t)&p.supply.tail, .mask = SIZE - 1 };
	uint64_t some[SIZE];

	for (uint32_t done = 0, turn = 0; done < COUNT; turn++) {
		uint32_t n = RTE_MIN(batch(turn), COUNT - done), lost;

		for (uint32_t i = 0; i < n; i++)
			some[i] = nth(done + i);
		lost = pio_supply_put(&r, some, n);
		done += n - lost;
		if (lost == n)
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
		uint32_t n = RTE_MIN(batch(turn), COUNT - done);
		uint64_t drops = p.drops; /* only this thread writes it */

		for (uint32_t i = 0; i < n; i++)
			some[i] = (void *)(uintptr_t)nth(done + i);
		pio_mp_enqueue(mp, some, n);
		drops = p.drops - drops;
		done += n - drops;
		if (drops == n)
			sched_yield();
	}
	return arg;
}

static void *returned_queue(void *arg)
{
	struct pio_tx t = { .f = { .stride = sizeof(*mbufs) }, .returned = (uintptr_t)p.returned.buf,
			    .head = (uintptr_t)&p.returned.head, .tail = (uintptr_t)&p.returned.tail,
			    .own = nth(0), .own_len = MBUFS * sizeof(*mbufs), .mask = SIZE - 1 };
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
	else
		return 5;
	printf("%u went through\n", COUNT);
	return 0;
}
