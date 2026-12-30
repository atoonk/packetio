//go:build linux && cgo && dpdk && (amd64 || arm64)

#include "fakeport.h"

#ifdef __x86_64__
#pragma GCC target("ssse3,sse4.2,rtm")
#endif

#include <rte_config.h>
#include <rte_ethdev.h>
#include <rte_mempool.h>

#include <string.h>

#define FAKE_PORT (RTE_MAX_ETHPORTS - 1)

static uint64_t offered[UINT16_MAX];
static uint32_t n_offered, n_taken, accept_max;
static int lie;
static void *data[RTE_MAX_QUEUES_PER_PORT];
static void *clbk[RTE_MAX_QUEUES_PER_PORT];

static int drive;
extern uint16_t pioFakeDriver(uint64_t *mbufs, uint16_t n); /* in fakeport.go */
static int drive_rx;
extern uint16_t pioFakeRxDriver(uint64_t *mbufs, uint16_t n);

static uint16_t fake_tx(void *q, struct rte_mbuf **pkts, uint16_t n)
{
	(void)q;
	if (drive)
		return pioFakeDriver((uint64_t *)pkts, n);
	memcpy(offered, pkts, n * sizeof(*pkts));
	n_offered = n;
	n_taken = n < accept_max ? n : accept_max;
	return lie ? n + 1 : n_taken;
}

static uint64_t given[UINT16_MAX];
static uint32_t n_given, next_given, burst_max = UINT16_MAX, group = 1;

static uint16_t fake_rx(void *q, struct rte_mbuf **pkts, uint16_t n)
{
	(void)q;
	if (drive_rx)
		return pioFakeRxDriver((uint64_t *)pkts, n);
	if (lie && next_given == n_given)
		return n + 1;
	if (group > 1 && n % 8 != 0)
		return 0; /* as rte_ethdev.h allows a driver */
	if (n > burst_max)
		n = burst_max;
	if (n > n_given - next_given)
		n = n_given - next_given;
	n -= n % group;
	memcpy(pkts, given + next_given, n * sizeof(*pkts));
	next_given += n;
	return n;
}

uint64_t *pio_fake_give(uint32_t n)
{
	n_given = n;
	next_given = 0;
	return given;
}

uint32_t pio_fake_left(void) { return n_given - next_given; }
void pio_fake_group(uint32_t n) { group = n; }
void pio_fake_burst_max(uint32_t n) { burst_max = n; }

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
void pio_fake_drive(int on) { drive = on; }
void pio_fake_drive_rx(int on) { drive_rx = on; }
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

/* ---- ports whose driver is in Go, for both directions and with any number of queues */

extern uint16_t pioFakeReceive(uint16_t port, uint16_t q, uint64_t *mbufs, uint16_t n);
extern uint16_t pioFakeSend(uint16_t port, uint16_t q, uint64_t *mbufs, uint16_t n);

#define DRIVEN 4 /* ports, below FAKE_PORT */
static void *driven[DRIVEN][RTE_MAX_QUEUES_PER_PORT];

static uint16_t driven_rx(void *q, struct rte_mbuf **pkts, uint16_t n)
{
	return pioFakeReceive((uintptr_t)q >> 16, (uint16_t)(uintptr_t)q, (uint64_t *)pkts, n);
}

static uint16_t driven_tx(void *q, struct rte_mbuf **pkts, uint16_t n)
{
	return pioFakeSend((uintptr_t)q >> 16, (uint16_t)(uintptr_t)q, (uint64_t *)pkts, n);
}

int pio_fake_driven(uint32_t i)
{
	const uint16_t port = FAKE_PORT - 1 - i;
	struct rte_eth_fp_ops *p = &rte_eth_fp_ops[port];

	if (i >= DRIVEN)
		return -1;
	for (uint32_t q = 0; q < RTE_MAX_QUEUES_PER_PORT; q++)
		driven[i][q] = (void *)((uintptr_t)port << 16 | q);
	p->txq.data = p->rxq.data = driven[i];
	p->txq.clbk = p->rxq.clbk = clbk;
	p->tx_pkt_burst = driven_tx;
	p->rx_pkt_burst = driven_rx;
	return port;
}

const char *pio_fake_mempool_ops(uint32_t i)
{
	return i < rte_mempool_ops_table.num_ops ? rte_mempool_ops_table.ops[i].name : NULL;
}
