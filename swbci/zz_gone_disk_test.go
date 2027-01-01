//go:build linux

package csi

import (
	"os"
	"testing"
)

// Run by gone.sh, which prepares real mounts.
func TestRealGoneDisk(t *testing.T) {
	raw, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		t.Fatal(err)
	}
	e := ext4Errors{}
	dead, on := podsOnDeadFilesystems(string(raw), func(p string) error { _, err := os.Lstat(p); return err }, e.stopped)
	t.Logf("dead %v, pods %v", dead, on)
	if got, want := on["uid-gone"] != "", os.Getenv("WANT") == "gone"; got != want {
		t.Errorf("pod on the disk is on a dead filesystem: %v, want %v", got, want)
	}
	if on["uid-stays"] != "" {
		t.Error("a pod on a healthy disk is on a dead filesystem")
	}
}
