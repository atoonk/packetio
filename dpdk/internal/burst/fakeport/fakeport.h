#ifndef PACKETIO_DPDK_FAKEPORT_H
#define PACKETIO_DPDK_FAKEPORT_H

#include <stdint.h>

uint16_t  pio_fake_port(void);
int       pio_fake_install(void);
void      pio_fake_accept(uint32_t n);
void      pio_fake_lie(int on);
uint64_t *pio_fake_took(uint32_t *offered, uint32_t *taken);
void      pio_fake_drive(int on);
void      pio_fake_drive_rx(int on);
uint16_t  pio_fake_burst(uint64_t *mbufs, uint16_t n);

uint64_t *pio_fake_give(uint32_t n);
uint32_t  pio_fake_left(void);
void      pio_fake_group(uint32_t n);
void      pio_fake_burst_max(uint32_t n);
uint16_t  pio_fake_rx_burst(uint64_t *mbufs, uint16_t n);

int       pio_fake_driven(uint32_t i);

const char *pio_fake_mempool_ops(uint32_t i);

#endif
