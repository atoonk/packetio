//go:build linux && cgo && dpdk && packetio_checked && (amd64 || arm64)

package burst

// #cgo CFLAGS: -DPIO_CHECKED
import "C"
