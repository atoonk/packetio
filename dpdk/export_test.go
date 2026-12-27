//go:build linux && cgo && dpdk && (amd64 || arm64)

package dpdk

// BreakRx has the driver give back a buffer that is not from this device, after
// which the queue is out of service. It takes effect at the next Fill.
func BreakRx(q *RxQueue) { q.pool.Returned.PushOne(1) }
