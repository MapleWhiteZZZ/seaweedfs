package lifecycle

import (
	"errors"
	"path/filepath"
	"testing"
)

// The record of an expansion: the stores' size first, what hosts see once the
// stores have it, neither ever smaller, and the same after a restart.
func TestAnExpansionIsRecordedInTwoSteps(t *testing.T) {
	const mib = 1 << 20
	dir := filepath.Join(t.TempDir(), "volumes")
	s, err := OpenFileStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	spec := VolumeSpec{VolumeID: "v1", SizeBytes: mib, ReplicationFactor: 3}
	if _, err := s.CreateVolume(spec); err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		what          string
		change        func() (VolumeRecord, error)
		shown, stores uint64
	}{
		{"asked for 4 MiB while hosts see 2", func() (VolumeRecord, error) { return s.GrowVolume("v1", 4*mib, 2*mib) }, 2 * mib, 4 * mib},
		{"the stores have it", func() (VolumeRecord, error) { return s.VolumeGrown("v1", 4*mib) }, 4 * mib, 4 * mib},
		{"a late, smaller result", func() (VolumeRecord, error) { return s.VolumeGrown("v1", mib) }, 4 * mib, 4 * mib},
		{"asked for less than hosts see", func() (VolumeRecord, error) { return s.GrowVolume("v1", 3*mib, mib) }, 4 * mib, 4 * mib},
		{"asked for 8 MiB", func() (VolumeRecord, error) { return s.GrowVolume("v1", 8*mib, 0) }, 4 * mib, 8 * mib},
		{"asked for 6 MiB instead", func() (VolumeRecord, error) { return s.GrowVolume("v1", 6*mib, 0) }, 4 * mib, 6 * mib},
	} {
		rec, err := step.change()
		if err != nil {
			t.Fatalf("%s: %v", step.what, err)
		}
		if rec.SizeBytes() != step.shown || rec.StoreBytes() != step.stores || rec.Spec.SizeBytes != mib {
			t.Fatalf("%s: hosts see %d, stores %d, created with %d; want %d, %d, %d", step.what, rec.SizeBytes(), rec.StoreBytes(), rec.Spec.SizeBytes, step.shown, step.stores, mib)
		}
		if snap, _ := s.GetVolumeSnapshot("v1"); snap != rec {
			t.Fatalf("%s: the snapshot has %+v, the record is %+v", step.what, snap, rec)
		}
		again, err := OpenFileStore(dir)
		if err != nil {
			t.Fatal(err)
		}
		if got, _ := again.GetVolume("v1"); got != rec {
			t.Fatalf("%s: after a restart %+v, want %+v", step.what, got, rec)
		}
	}
}

// CreateVolume again is the same volume with the size it was created with and
// with the size it has now; the size it is still growing to is another's.
func TestACreationIsRepeatedAfterAnExpansion(t *testing.T) {
	const mib = 1 << 20
	s, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spec := VolumeSpec{VolumeID: "v1", SizeBytes: mib, ReplicationFactor: 1}
	first, err := s.CreateVolume(spec)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.VolumeGrown("v1", 2*mib); err != nil {
		t.Fatal(err)
	}
	want, err := s.GrowVolume("v1", 4*mib, 0)
	if err != nil {
		t.Fatal(err)
	}
	for size, conflict := range map[uint64]bool{mib: false, 2 * mib: false, 3 * mib: true, 4 * mib: true} {
		spec.SizeBytes = size
		rec, err := s.CreateVolume(spec)
		if conflict != errors.Is(err, ErrVolumeConflict) || !conflict && (err != nil || rec != want) {
			t.Errorf("CreateVolume with %d MiB: %+v, %v", size/mib, rec, err)
		}
	}
	if want.Spec != first.Spec {
		t.Errorf("the creation's request is now %+v, was %+v", want.Spec, first.Spec)
	}
	for what, change := range map[string]func(string, uint64) (VolumeRecord, error){
		"GrowVolume":  func(id string, n uint64) (VolumeRecord, error) { return s.GrowVolume(id, n, 0) },
		"VolumeGrown": s.VolumeGrown,
	} {
		if _, err := change("v2", mib); !errors.Is(err, ErrVolumeNotFound) {
			t.Errorf("%s of an unknown volume: %v", what, err)
		}
	}
}

// A replica that is placed after an expansion was asked for gets a store of
// the size the others grow to.
func TestANewReplicaHasTheSizeTheStoresGrowTo(t *testing.T) {
	const mib = 1 << 20
	vol := VolumeRecord{Spec: VolumeSpec{VolumeID: "v1", SizeBytes: mib, ReplicationFactor: 1}, GrownBytes: 2 * mib, GrowToBytes: 4 * mib}
	node := func(free uint64) []NodeRegistration {
		return []NodeRegistration{{ServerID: "node-a", Addr: "192.0.2.1:9101", Pools: []StoragePool{{PoolID: "pool-a", TotalBytes: 1 << 30, FreeBytes: free, BlockSize: 4096}}}}
	}
	if plan := PlanPlacement(vol, node(3*mib)); plan.EnoughCandidates() {
		t.Errorf("a node with 3 MiB free takes a store of 4 MiB: %+v", plan)
	}
	if plan := PlanPlacement(vol, node(4*mib)); !plan.EnoughCandidates() {
		t.Errorf("a node with 4 MiB free does not take a store of 4 MiB: %+v", plan)
	}
	plan, err := PlanBlockVolumeWorkloads(vol, PlacementIntent{VolumeID: "v1", DesiredRF: 1, Slots: []PlacementSlotIntent{{ServerID: "node-a", PoolID: "pool-a", Source: PlacementSourceBlankPool}}},
		[]NodeRegistration{nodeForWorkload("node-a", "192.0.2.1:9201", "192.0.2.1:9101")}, WorkloadPlanConfig{ISCSIPortBase: 3260, IQNPrefix: "iqn.test"})
	if err != nil || plan.SizeBytes != 4*mib {
		t.Errorf("the workload of a new replica has %d bytes, %v; want 4 MiB", plan.SizeBytes, err)
	}
}
