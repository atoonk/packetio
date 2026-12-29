//go:build linux && cgo && dpdk && (amd64 || arm64)

package eal

import "testing"

// WithEALArgs was a no-op for a while: the option was recorded and never read.
// This is the check that it reaches the environment's argument list.
func TestArgsExtraReachesArgv(t *testing.T) {
	got := Args{Devices: []string{"net_null0"}, Extra: []string{"--legacy-mem"}}.argv()
	last := got[len(got)-1]
	if last != "--legacy-mem" {
		t.Fatalf("argv = %q; the extra argument did not reach it", got)
	}
}

func TestTxEmptyBurstHelps(t *testing.T) {
	for driver, want := range map[string]bool{"net_bnxt": true, "net_virtio": false, "net_ixgbe": false, "mlx5_pci": false, "": false} {
		if TxEmptyBurstHelps(driver) != want {
			t.Errorf("%q: %v", driver, !want)
		}
	}
}

func TestTxCleanupMiscounts(t *testing.T) {
	for driver, want := range map[string]bool{
		"net_ixgbe": true, "net_ixgbe_vf": true, "net_i40e": true, "net_ice": true, "net_ice_dcf": true,
		"net_txgbe_vf": true, "net_ngbe": true, "net_ena": false, "net_e1000_igb": false, "mlx5_pci": false, "": false,
	} {
		if TxCleanupMiscounts(driver) != want {
			t.Errorf("%q: %v", driver, !want)
		}
	}
}

func TestTxBurstMost(t *testing.T) {
	for driver, want := range map[string]int{
		"net_memif": 128, "net_failsafe": 128, "net_bonding": 128,
		"net_ixgbe": 65535, "net_null": 65535, "mlx5_pci": 65535, "": 65535,
	} {
		if got := TxBurstMost(driver); got != want {
			t.Errorf("%q: %d, want %d", driver, got, want)
		}
	}
}

// On iavf the call corrupts the driver's ring, so the answer must not depend on
// anything but the name; every other driver needs it to get its last frames
// back.
func TestTxCleanupWorks(t *testing.T) {
	for driver, want := range map[string]bool{
		"net_iavf": false, "net_ice": true, "net_ixgbe": true, "net_ixgbe_vf": true,
		"net_i40e": true, "net_null": true, "mlx5_pci": true, "": true,
	} {
		if TxCleanupWorks(driver) != want {
			t.Errorf("%q: %v", driver, !want)
		}
	}
}
