//go:build linux && cgo && dpdk && (amd64 || arm64)

package eal

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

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

// Where cards work without an IOMMU, DPDK has to be told so when it starts without one.
func TestArgsWithoutIOMMU(t *testing.T) {
	was := noIOMMU
	t.Cleanup(func() { noIOMMU = was })
	noIOMMU = filepath.Join(t.TempDir(), "mode")
	for _, c := range []struct {
		mode string
		args Args
		want bool
	}{
		{"Y\n", Args{Later: true}, true},
		{"1\n", Args{Later: true}, true},
		{"N\n", Args{Later: true}, false},
		{"", Args{Later: true}, false},
		{"Y\n", Args{Later: true, NoHuge: true}, false},         // for virtual devices only
		{"Y\n", Args{Devices: []string{"0000:01:00.0"}}, false}, // DPDK sees the card itself
	} {
		if err := os.WriteFile(noIOMMU, []byte(c.mode), 0o600); err != nil {
			t.Fatal(err)
		}
		if got := slices.Contains(c.args.argv(), "--iova-mode=pa"); got != c.want {
			t.Errorf("%q, %+v: %v", c.mode, c.args, c.args.argv())
		}
	}
	noIOMMU += "none"
	if withoutIOMMU() {
		t.Error("vfio is not there")
	}
}
