#ifndef PACKETIO_DPDK_FAKEPORT_H
#define PACKETIO_DPDK_FAKEPORT_H

#include <stdint.h>

uint16_t  pio_fake_port(void);
int       pio_fake_install(void);
void      pio_fake_accept(uint32_t n);
void      pio_fake_lie(int on);
uint64_t *pio_fake_took(uint32_t *offered, uint32_t *taken);
uint16_t  pio_fake_burst(uint64_t *mbufs, uint16_t n);

uint64_t *pio_fake_give(uint32_t n);
uint16_t  pio_fake_rx_burst(uint64_t *mbufs, uint16_t n);

/* The first of frames frames whose start pio_frame_of gets wrong, for an offset
 * at its start, middle or last byte, or frames if there is none. */
uint64_t pio_fake_frame_of_differs(uint64_t stride, uint64_t inv, uint64_t frames);

#endif
