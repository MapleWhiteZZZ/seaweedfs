package master

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
)

// The status answer names the volume's own address while its primary reports
// a write-through frontend, and says so also before the address is known.
func TestTheStatusAnswerHasTheAddressOfAWriteThroughVolume(t *testing.T) {
	h := newTestMasterWithControllerConfig(t, t.TempDir(), authority.TopologyControllerConfig{ExpectedSlotsPerVolume: 3})
	defer closeTestMaster(t, h)
	seedObservationSnapshotVolume(t, h)
	seedRF3PlacementForServers(t, h, "pvc-a", "node-a", "node-b", "node-c")
	ingestObservationSnapshotRF3(t, h, true, true, true)
	if _, err := h.RunLifecycleProductTick(); err != nil {
		t.Fatalf("product tick: %v", err)
	}
	line := waitAuthorityLine(t, h.Publisher(), "pvc-a")
	at := time.Now().UTC()
	primaryServes := func(fronts ...authority.FrontendTargetFact) {
		t.Helper()
		at = at.Add(time.Second)
		if err := ingestV11(h, authority.Observation{ServerID: h.workspaceSourceHost("pvc-a", line.ReplicaID, line.Epoch), ObservedAt: at, Server: authority.ServerFact{Reachable: true, Eligible: true},
			Slots: []authority.SlotFact{{VolumeID: "pvc-a", ReplicaID: line.ReplicaID, DataAddr: "192.0.2.1:19101", CtrlAddr: "192.0.2.1:19102",
				Reachable: true, ReadyForPrimary: true, Eligible: true, EvidenceScore: 30, Frontends: fronts}}}); err != nil {
			t.Fatal(err)
		}
	}
	service := func() *control.VolumeService {
		t.Helper()
		resp, err := newServices(h).QueryVolumeStatus(context.Background(), &control.StatusRequest{VolumeId: "pvc-a"})
		if err != nil {
			t.Fatal(err)
		}
		return resp.Service
	}
	back := authority.FrontendTargetFact{Protocol: "nvme", Addr: "192.0.2.1:4420", NQN: "nqn.test:pvc-a", NSID: 1}
	through := back
	through.WriteThrough = true

	primaryServes(through)
	if s := service(); s != nil {
		t.Fatalf("a master that keeps no addresses answers %v", s)
	}
	h.cfg.VolumeServices = true
	if s := service(); s == nil || s.Addr != "" {
		t.Fatalf("before the address is known: %v, want one that is empty", s)
	}
	if got, want := h.WriteThroughPrimaries(), []PrimaryFrontend{{VolumeID: "pvc-a", ReplicaID: line.ReplicaID, Protocol: "nvme", Addr: "192.0.2.1:4420"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("primaries %v, want %v", got, want)
	}
	h.SetVolumeServiceAddr("pvc-a", "198.51.100.9:4420")
	if s := service(); s.GetAddr() != "198.51.100.9:4420" {
		t.Fatalf("service %v, want the address it was given", s)
	}
	primaryServes(back)
	if s, p := service(), h.WriteThroughPrimaries(); s != nil || len(p) != 0 {
		t.Fatalf("the primary has a volatile cache: service %v, primaries %v; want none", s, p)
	}
	primaryServes()
	if s, p := service(), h.WriteThroughPrimaries(); s != nil || len(p) != 0 {
		t.Fatalf("the primary has no frontend: service %v, primaries %v; want none", s, p)
	}
	if !h.HasVolume("pvc-a") || h.HasVolume("pvc-b") {
		t.Fatal("HasVolume: want pvc-a and not pvc-b")
	}
}
