//go:build linux && cgo && dpdk && (amd64 || arm64)

#include "fakeport.h"
#include "../burst.h"

#ifdef __x86_64__
#pragma GCC target("ssse3,sse4.2,rtm")
#endif

#include <rte_config.h>
#include <rte_ethdev.h>

#include <string.h>

#define FAKE_PORT (RTE_MAX_ETHPORTS - 1)

static uint64_t offered[UINT16_MAX];
static uint32_t n_offered, n_taken, accept_max;
static int lie;
static void *data[RTE_MAX_QUEUES_PER_PORT];
static void *clbk[RTE_MAX_QUEUES_PER_PORT];

static uint16_t fake_tx(void *q, struct rte_mbuf **pkts, uint16_t n)
{
	(void)q;
	memcpy(offered, pkts, n * sizeof(*pkts));
	n_offered = n;
	n_taken = n < accept_max ? n : accept_max;
	return lie ? n + 1 : n_taken;
}

static uint64_t given[UINT16_MAX];
static uint32_t n_given;

static uint16_t fake_rx(void *q, struct rte_mbuf **pkts, uint16_t n)
{
	(void)q;
	if (lie)
		return n + 1;
	if (n > n_given)
		n = n_given;
	memcpy(pkts, given, n * sizeof(*pkts));
	n_given = 0;
	return n;
}

uint64_t *pio_fake_give(uint32_t n)
{
	n_given = n;
	return given;
}

uint16_t pio_fake_rx_burst(uint64_t *mbufs, uint16_t n)
{
	return rte_eth_rx_burst(FAKE_PORT, 0, (struct rte_mbuf **)mbufs, n);
}

uint16_t pio_fake_port(void) { return FAKE_PORT; }

int pio_fake_install(void)
{
	struct rte_eth_fp_ops *p = &rte_eth_fp_ops[FAKE_PORT];

	data[0] = data; /* anything but NULL */
	p->txq.data = data;
	p->txq.clbk = clbk;
	p->tx_pkt_burst = fake_tx;
	p->rxq.data = data;
	p->rxq.clbk = clbk;
	p->rx_pkt_burst = fake_rx;
	accept_max = UINT16_MAX;
	return 0;
}

void pio_fake_accept(uint32_t n) { accept_max = n; }
void pio_fake_lie(int on) { lie = on; }

uint64_t *pio_fake_took(uint32_t *n, uint32_t *taken)
{
	*n = n_offered;
	*taken = n_taken;
	n_offered = n_taken = 0;
	return offered;
}

uint16_t pio_fake_burst(uint64_t *mbufs, uint16_t n)
{
	return rte_eth_tx_burst(FAKE_PORT, 0, (struct rte_mbuf **)mbufs, n);
}

uint64_t pio_fake_frame_of_differs(uint64_t stride, uint64_t inv, uint64_t frames)
{
	uint64_t f, start;

	for (f = 0, start = 0; f < frames; f++, start += stride)
		if (pio_frame_of(start, stride, inv) != start ||
		    pio_frame_of(start + stride / 2, stride, inv) != start ||
		    pio_frame_of(start + stride - 1, stride, inv) != start)
			return f;
	return frames;
}
