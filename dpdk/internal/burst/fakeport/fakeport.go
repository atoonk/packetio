//go:build linux && cgo && dpdk && (amd64 || arm64)

// Package fakeport puts a pretend port into DPDK's own table of ports, so that
// tests can run the C half of the packet path, rte_eth_tx_burst included,
// without a device and without DPDK having been started.
//
// Only tests import it.
package fakeport

/*
#cgo CFLAGS: -I/usr/include/dpdk -Wall
#cgo amd64 CFLAGS: -I/usr/include/x86_64-linux-gnu/dpdk
#cgo arm64 CFLAGS: -I/usr/include/aarch64-linux-gnu/dpdk
#cgo LDFLAGS: -lrte_ethdev -lrte_mbuf -lrte_mempool -lrte_eal
#include "fakeport.h"
*/
import "C"

import "unsafe"

// Port is the pretend port's number.
func Port() uint16 { return uint16(C.pio_fake_port()) }

// Install makes the port exist. Not safe for tests that run in parallel.
func Install() { C.pio_fake_install() }

// Accept sets how many mbufs the next bursts take at most.
func Accept(n int) { C.pio_fake_accept(C.uint32_t(n)) }

// Lie makes bursts claim to have taken more than they were offered.
func Lie(on bool) {
	var v C.int
	if on {
		v = 1
	}
	C.pio_fake_lie(v)
}

// Took returns the mbufs the last burst was offered, and how many it took. The
// slice is only good until the next burst.
func Took() (offered []uint64, taken int) {
	var n, k C.uint32_t
	p := C.pio_fake_took(&n, &k)
	return unsafe.Slice((*uint64)(unsafe.Pointer(p)), int(n)), int(k)
}

// Burst is the plain burst call, for comparison in benchmarks.
func Burst(mbufs []uint64) int {
	return int(C.pio_fake_burst((*C.uint64_t)(unsafe.Pointer(&mbufs[0])), C.uint16_t(len(mbufs))))
}

// Give is what the next receive burst returns.
func Give(mbufs []uint64) {
	p := C.pio_fake_give(C.uint32_t(len(mbufs)))
	copy(unsafe.Slice((*uint64)(unsafe.Pointer(p)), len(mbufs)), mbufs)
}

// RxBurst is the plain receive burst, for comparison in benchmarks.
func RxBurst(out []uint64) int {
	return int(C.pio_fake_rx_burst((*C.uint64_t)(unsafe.Pointer(&out[0])), C.uint16_t(len(out))))
}

// FrameOfDiffers is the first of so many frames, stride apart, whose start the C
// half gets wrong, or frames if it gets none wrong.
func FrameOfDiffers(stride int, inv uint64, frames int) int {
	return int(C.pio_fake_frame_of_differs(C.uint64_t(stride), C.uint64_t(inv), C.uint64_t(frames)))
}
