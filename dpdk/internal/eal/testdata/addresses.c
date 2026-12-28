/* Addresses and descriptors that name nothing, for the undefined behaviour sanitizer: what a
 * driver or a caller gives may be anything, and C may not even add to a pointer made of it.
 *
 * TestAddressesWithSanitizer builds and runs this. */
#include "../../burst/burst.c"

#include <stdio.h>
#include <stdlib.h>

#define STRIDE 2048
#define FRAMES 16
#define N      32

static uint8_t *region;
static uint64_t given[N];
static uint32_t n_given;
static void *any[RTE_MAX_QUEUES_PER_PORT];

static uint16_t gives(void *q, struct rte_mbuf **pkts, uint16_t n)
{
	(void)q;
	n = RTE_MIN(n, n_given);
	memcpy(pkts, given, n * sizeof(*pkts));
	n_given = 0;
	return n;
}

static int offered;

static uint16_t refuses(void *q, struct rte_mbuf **pkts, uint16_t n)
{
	(void)q, (void)pkts, (void)n;
	offered++;
	return 0;
}

#define EXPECT(what) do { if (!(what)) { fprintf(stderr, "%s\n", #what); exit(3); } } while (0)

int main(void)
{
	struct rte_eth_fp_ops *ops = &rte_eth_fp_ops[RTE_MAX_ETHPORTS - 1];
	struct pio_frames f = { .region_len = STRIDE * FRAMES, .stride = STRIDE,
				.buf_off = sizeof(struct rte_mbuf), .buf_len = STRIDE - sizeof(struct rte_mbuf) };
	uint64_t supply[64] = { 0 }, returned[64], mbufs[N], frames[N] = { 0 };
	struct pio_index at = { 0 }, none = { 0 };
	static uint8_t mem[N * 64];
	struct pio_desc into[N], from[N], out[N];
	struct pio_tx_count c = { 0 };

	if (posix_memalign((void **)&region, STRIDE, STRIDE * FRAMES) != 0)
		return 4;
	memset(region, 0, STRIDE * FRAMES);
	f.region = (uintptr_t)region;
	ops->rxq.data = ops->rxq.clbk = ops->txq.data = ops->txq.clbk = any;
	ops->rx_pkt_burst = gives;
	ops->tx_pkt_burst = refuses;

	const uint64_t bad[] = { 0, 1, 64, 4096, f.region - 1, f.region - 64, f.region + 8, f.region + STRIDE / 2,
				 f.region + STRIDE * FRAMES, f.region + STRIDE * FRAMES + 7, 1ull << 63,
				 ~0ull, ~0ull - 7, ~0ull - 191, ~0ull - 255, ~0ull - 4096 };

	for (uint32_t k = 0; k < RTE_DIM(bad); k++) {
		struct pio_rx r = { .f = f, .port = RTE_MAX_ETHPORTS - 1 };
		struct pio_rx_into ri = { .f = f, .port = RTE_MAX_ETHPORTS - 1, .supply = (uintptr_t)supply,
					  .index = (uintptr_t)&at, .returned = (uintptr_t)&none, .mask = 63,
					  .starts = pio_starts_of(f.stride, f.region_len) };
		struct pio_tx t = { .f = f, .port = RTE_MAX_ETHPORTS - 1, .most = UINT16_MAX,
				    .returned = (uintptr_t)returned, .index = (uintptr_t)&at, .mask = 63,
				    .own = f.region, .starts = pio_starts_of(f.stride, f.region_len) };

		for (uint32_t i = 0; i < N; i++) {
			given[i] = bad[(i + k) % RTE_DIM(bad)];
			into[i] = (struct pio_desc){ .addr = i * 64, .len = 64 };
			from[i] = (struct pio_desc){ .addr = i * 64, .len = 60 };
			out[i] = (struct pio_desc){ .addr = bad[(i + k) % RTE_DIM(bad)], .len = i % 3 ? 60 : ~0u };
		}
		n_given = N;
		pio_rx_recv(&r, into, N, mbufs);
		EXPECT(r.n == 0 && r.refused == N);
		for (uint32_t i = 0; i < N; i++)
			into[i] = (struct pio_desc){ .addr = i * 64, .len = 64 };
		n_given = N;
		pio_rx_copy(&ri, mem, sizeof(mem), into, N, N, N, mbufs);
		EXPECT(ri.got == N && ri.seen == 0 && ri.n == 0 && at.head == at.tail);
		pio_tx_send(&t, out, N, mbufs, 0);
		EXPECT(t.sent == 0 && t.valid == 0);
		/* And a good length, so that only the address is wrong. */
		pio_tx_send(&t, &(struct pio_desc){ .addr = bad[k], .len = 60 }, 1, mbufs, 0);
		EXPECT(t.sent == 0 && t.valid == 0);
		if (bad[k] >= sizeof(mem)) {
			pio_tx_copy(&t, mem, sizeof(mem), &(struct pio_desc){ .addr = bad[k], .len = 60 },
				    0, frames, 1, mbufs, &c);
			EXPECT(t.valid == 0);
		}
		pio_tx_copy(&t, mem, sizeof(mem), out, 0, frames, 1, mbufs, &c);
		EXPECT(t.valid == 0);
		returned[at.tail & 63] = bad[k];
		at.tail++;
		pio_tx_copy(&t, mem, sizeof(mem), from, 1, NULL, 1, mbufs, &c);
		EXPECT(t.valid == UINT32_MAX && at.head + 1 == at.tail);
		EXPECT(offered == 0);
		at.tail--;
	}
	printf("all were refused\n");
	return 0;
}
