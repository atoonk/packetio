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

// Lie makes bursts claim to have taken more than they were offered, and receive bursts to
// have given more than was asked for, once what Give gave is gone.
func Lie(on bool) {
	var v C.int
	if on {
		v = 1
	}
	C.pio_fake_lie(v)
}

var driver func(mbufs []uint64) int

// Drive has f be the driver: it gets the very array a burst was called with, and may
// change it. With nil the port is itself again.
func Drive(f func(mbufs []uint64) int) {
	driver = f
	var on C.int
	if f != nil {
		on = 1
	}
	C.pio_fake_drive(on)
}

//export pioFakeDriver
func pioFakeDriver(mbufs *C.uint64_t, n C.uint16_t) C.uint16_t {
	return C.uint16_t(driver(unsafe.Slice((*uint64)(unsafe.Pointer(mbufs)), int(n))))
}

var rxDriver func(out []uint64) int

// DriveRx has f be the driver for receive bursts: it fills the array one was called with.
// With nil the port gives what Give gave it again.
func DriveRx(f func(out []uint64) int) {
	rxDriver = f
	var on C.int
	if f != nil {
		on = 1
	}
	C.pio_fake_drive_rx(on)
}

//export pioFakeRxDriver
func pioFakeRxDriver(mbufs *C.uint64_t, n C.uint16_t) C.uint16_t {
	return C.uint16_t(rxDriver(unsafe.Slice((*uint64)(unsafe.Pointer(mbufs)), int(n))))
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

// Left is how many of the mbufs from Give no burst has taken yet.
func Left() int { return int(C.pio_fake_left()) }

// BurstMax is the most a receive burst returns, however many are asked for.
func BurstMax(n int) { C.pio_fake_burst_max(C.uint32_t(n)) }

// Group makes receive bursts give packets in groups of n only, as vector drivers do. With
// n above 1 they also give nothing to whoever asks for a number that 8 does not divide.
func Group(n int) { C.pio_fake_group(C.uint32_t(n)) }

// Give is what the next receive bursts return, in this order. What bursts have
// left of an earlier Give is gone.
func Give(mbufs []uint64) {
	p := C.pio_fake_give(C.uint32_t(len(mbufs)))
	copy(unsafe.Slice((*uint64)(unsafe.Pointer(p)), len(mbufs)), mbufs)
}

// RxBurst is the plain receive burst, for comparison in benchmarks.
func RxBurst(out []uint64) int {
	return int(C.pio_fake_rx_burst((*C.uint64_t)(unsafe.Pointer(&out[0])), C.uint16_t(len(out))))
}

// Driver is a port's driver. Both get the very array a burst was called with. They run on the
// thread that made the call, and may use the port's mempool as a driver does.
type Driver interface {
	Receive(queue int, mbufs []uint64) int
	Send(queue int, mbufs []uint64) int
}

var drivers = map[uint16]Driver{}

// Driven makes the pretend port i, one of four, that has this driver, and returns its number. Not
// while another thread uses such a port.
func Driven(i int, d Driver) uint16 {
	port := C.pio_fake_driven(C.uint32_t(i))
	if port < 0 {
		panic("fakeport: there are four such ports")
	}
	drivers[uint16(port)] = d
	return uint16(port)
}

//export pioFakeReceive
func pioFakeReceive(port, q C.uint16_t, mbufs *C.uint64_t, n C.uint16_t) C.uint16_t {
	return C.uint16_t(drivers[uint16(port)].Receive(int(q), unsafe.Slice((*uint64)(unsafe.Pointer(mbufs)), int(n))))
}

//export pioFakeSend
func pioFakeSend(port, q C.uint16_t, mbufs *C.uint64_t, n C.uint16_t) C.uint16_t {
	return C.uint16_t(drivers[uint16(port)].Send(int(q), unsafe.Slice((*uint64)(unsafe.Pointer(mbufs)), int(n))))
}

// MempoolOps are the kinds of mempool that DPDK has.
func MempoolOps() (names []string) {
	for i := C.uint32_t(0); ; i++ {
		name := C.pio_fake_mempool_ops(i)
		if name == nil {
			return names
		}
		names = append(names, C.GoString(name))
	}
}
