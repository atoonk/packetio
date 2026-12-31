/* What pio_stop makes of a driver that says that it has stopped, with ports that are not there. TestStopLooksAtTheQueues
 * runs it. */
#include <rte_ethdev.h>

static struct { int stop, info, rx_told, tx_told; uint8_t rx[2], tx[2]; } card;

static int card_stop(uint16_t port) { (void)port; return card.stop; }
static int card_info(uint16_t port, struct rte_eth_dev_info *info)
{
	(void)port;
	info->nb_rx_queues = info->nb_tx_queues = 2;
	return card.info;
}
static int card_rxq(uint16_t port, uint16_t q, struct rte_eth_rxq_info *info)
{
	(void)port;
	info->queue_state = card.rx[q];
	return card.rx_told;
}
static int card_txq(uint16_t port, uint16_t q, struct rte_eth_txq_info *info)
{
	(void)port;
	info->queue_state = card.tx[q];
	return card.tx_told;
}
#define rte_eth_dev_stop card_stop
#define rte_eth_dev_info_get card_info
#define rte_eth_rx_queue_info_get card_rxq
#define rte_eth_tx_queue_info_get card_txq
#include "../shim.c"
#include "../arena.c"

int main(void)
{
	char err[256];
	int bad = 0;
#define CHECK(life, want) do { \
	int got = pio_stop(0, life, err, sizeof(err)); \
	if ((got != 0) != (want)) { printf("line %d: %d\n", __LINE__, got); bad = 1; } \
} while (0)
	CHECK(1, 0);
	card.rx[1] = RTE_ETH_QUEUE_STATE_STARTED;
	CHECK(1, 1);
	CHECK(0, 0); /* a port without arenas: as ever */
	card.rx_told = -ENOTSUP;
	CHECK(1, 0);
	card.rx[1] = RTE_ETH_QUEUE_STATE_STOPPED;
	card.rx_told = -EIO;
	CHECK(1, 1);
	CHECK(0, 0);
	card.rx_told = 0;
	card.tx_told = -EIO;
	CHECK(1, 1);
	card.tx_told = -ENOTSUP;
	CHECK(1, 0);
	card.tx_told = 0;
	card.info = -EIO;
	CHECK(1, 1);
	CHECK(0, 0);
	card.info = 0;
	CHECK(1, 0);
	card.rx[1] = RTE_ETH_QUEUE_STATE_STOPPED;
	card.tx[1] = RTE_ETH_QUEUE_STATE_STARTED;
	CHECK(1, 1);
	card.tx[1] = RTE_ETH_QUEUE_STATE_STOPPED;
	card.stop = -EIO;
	CHECK(1, 1);
	card.stop = 0;
	CHECK(2, 1); /* another device has the number */
	if (!bad)
		printf("all as they should be\n");
	return bad;
}
