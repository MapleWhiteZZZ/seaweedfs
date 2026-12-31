package master

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func poolOn(t *testing.T, h *Host, server, address string) {
	t.Helper()
	if _, err := h.Lifecycle().Nodes.RegisterNode(lifecycle.NodeRegistration{ServerID: server, DataAddr: address + ":9201", CtrlAddr: address + ":9101",
		Pools: []lifecycle.StoragePool{{PoolID: "default", TotalBytes: 1 << 30, FreeBytes: 1 << 30, BlockSize: 4096}}}); err != nil {
		t.Fatal(err)
	}
}

// clockAt sets the clock of h to so many freshness windows after start.
func clockAt(h *Host, start time.Time, windows float64) {
	at := start.Add(time.Duration(windows * float64(h.cfg.Freshness.EffectiveFreshnessWindow())))
	h.ObservationHost().SetNowForTest(func() time.Time { return at })
}

// INV-AUTH-DELETE-LAUNCHED-001: a volume whose replicas the launcher runs is
// deleted although no holder releases it. Its replicas may go on reporting: it
// gets no assignment and no workload, and nobody gets its name. Its records and
// its ports go when none of its replicas is left, over restarts too.
func TestAServedVolumeIsDeletedWhenItsReplicasHaveStopped(t *testing.T) {
	ctx, authDir, lcDir := context.Background(), t.TempDir(), t.TempDir()
	h, lc, stop := hostOn(t, authDir, lcDir)
	defer func() { stop() }()
	report := func() {
		t.Helper()
		ingestRF3ObservationForServers(t, h, "pvc-a", "node-a", "node-b", "node-c", true, true, true)
		if _, err := h.RunLifecycleProductTick(); err != nil {
			t.Fatal(err)
		}
	}
	remove := func(want codes.Code, why string) {
		t.Helper()
		_, err := lc.DeleteVolume(ctx, &control.DeleteVolumeRequest{VolumeId: "pvc-a"})
		if status.Code(err) != want || !strings.Contains(status.Convert(err).Message(), why) {
			t.Fatalf("delete: %v, want %s %q", err, want, why)
		}
	}
	pass := func(deleted []string, left map[string][]string, records, assigned bool) {
		t.Helper()
		plan, err := h.RunLifecycleWorkloadPlanTick(lifecycle.WorkloadPlanConfig{})
		if err != nil || plan.PlannedVolumes != 0 || !reflect.DeepEqual(plan.DeletedVolumes, deleted) {
			t.Fatalf("the plan has %d workloads and the deleted volumes %v (%v), want 0 and %v", plan.PlannedVolumes, plan.DeletedVolumes, err, deleted)
		}
		if err := h.SettleVolumeDeletes(ctx, plan.DeletedVolumes, left); err != nil {
			t.Fatal(err)
		}
		_, recorded := h.Lifecycle().Volumes.GetVolume("pvc-a")
		_, placed := h.Lifecycle().Placements.GetPlacement("pvc-a")
		_, line := h.Publisher().VolumeAuthorityLine("pvc-a")
		if recorded != records || placed != records || line != assigned {
			t.Fatalf("with the replicas %v left: recorded=%t placed=%t assigned=%t, want %t %t %t", left, recorded, placed, line, records, records, assigned)
		}
		if _, err := lc.CreateVolume(ctx, createReq("pvc-a")); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("create under the name of a deleted volume: %v, want FailedPrecondition", err)
		}
	}
	for server, address := range map[string]string{"node-a": "192.0.2.1", "node-b": "192.0.2.2", "node-c": "192.0.2.3"} {
		poolOn(t, h, server, address)
	}
	seedRF3PlacementForServers(t, h, "pvc-a", "node-a", "node-b", "node-c")
	report()
	waitAuthorityLine(t, h.Publisher(), "pvc-a")

	// Nobody says here when its replicas have stopped.
	remove(codes.FailedPrecondition, "revoke the line")
	if h.Lifecycle().Deletions.Reserved("pvc-a") {
		t.Fatal("a refused delete is recorded")
	}

	// The reservation is written in two steps, and the first can be taken back:
	// its Deployments stay.
	h.cfg.LauncherRunsReplicas = true
	if _, err := h.Lifecycle().Deletions.Admit("pvc-a", launcherDeleteToken); err != nil {
		t.Fatal(err)
	}
	if plan, err := h.RunLifecycleWorkloadPlanTick(lifecycle.WorkloadPlanConfig{}); err != nil || plan.Unplanned["pvc-a"] == nil || plan.DeletedVolumes != nil {
		t.Fatalf("the plan for a deletion that is not committed: %+v (%v), want pvc-a in Unplanned only", plan, err)
	}

	// The master stops after the first write of a delete.
	if err := h.VolumeDeleteAuthority("pvc-a", launcherDeleteToken).Reserve(ctx); err != nil {
		t.Fatal(err)
	}
	stop()
	h, lc, stop = hostOn(t, authDir, lcDir)
	h.cfg.LauncherRunsReplicas = true
	start := time.Now()
	clockAt(h, start, 0)
	report()
	pass([]string{"pvc-a"}, map[string][]string{"pvc-a": {"r1", "r2", "r3"}}, true, true)
	all := "removed their data yet: r1 on node-a, r2 on node-b, r3 on node-c"
	remove(codes.FailedPrecondition, all)
	for _, windows := range []float64{.6, 1.2} {
		clockAt(h, start, windows)
		pass([]string{"pvc-a"}, map[string][]string{"pvc-a": {"r2"}}, true, false)
	}
	remove(codes.FailedPrecondition, "removed their data yet: r2 on node-b")
	// Somebody removes the pods by force, and their processes run on.
	report()
	pass([]string{"pvc-a"}, nil, true, false)
	remove(codes.FailedPrecondition, all)
	clockAt(h, start, 1.8)
	pass([]string{"pvc-a"}, nil, true, false)
	clockAt(h, start, 2.4)
	pass([]string{"pvc-a"}, nil, false, false)
	pass(nil, nil, false, false)
	remove(codes.OK, "")
}

// A delete that nobody repeats after a restart is finished as well.
func TestAVolumeDeleteIsFinishedWithoutAnotherRequest(t *testing.T) {
	ctx, authDir, lcDir := context.Background(), t.TempDir(), t.TempDir()
	h, _, stop := hostOn(t, authDir, lcDir)
	defer func() { stop() }()
	seedRF3PlacementForServers(t, h, "pvc-a", "node-a", "node-b", "node-c")
	ingestRF3ObservationForServers(t, h, "pvc-a", "node-a", "node-b", "node-c", true, true, true)
	if _, err := h.RunLifecycleProductTick(); err != nil {
		t.Fatal(err)
	}
	waitAuthorityLine(t, h.Publisher(), "pvc-a")
	if err := h.VolumeDeleteAuthority("pvc-a", launcherDeleteToken).Reserve(ctx); err != nil {
		t.Fatal(err)
	}
	stop()
	h, _, stop = hostOn(t, authDir, lcDir)
	start := time.Now()
	for _, pass := range []struct {
		windows  float64
		finished bool
	}{
		{0, false}, {.6, false}, // a replica may run that has not reported to this master yet
		{5, false}, {5.6, false}, // the master was paused
		{6.2, true},
	} {
		clockAt(h, start, pass.windows)
		if err := h.SettleVolumeDeletes(ctx, []string{"pvc-a"}, nil); err != nil {
			t.Fatal(err)
		}
		_, placed := h.Lifecycle().Placements.GetPlacement("pvc-a")
		if _, assigned := h.Publisher().VolumeAuthorityLine("pvc-a"); placed == pass.finished || assigned == pass.finished {
			t.Fatalf("after %v freshness windows the deleted volume is placed: %t, assigned: %t, want %t", pass.windows, placed, assigned, !pass.finished)
		}
	}
}

// Two volumes never have one port while a replica of the first may still run.
func TestADeletedVolumeKeepsItsPortsUntilItsReplicasHaveStopped(t *testing.T) {
	ctx := context.Background()
	h, lc, stop := hostOn(t, t.TempDir(), t.TempDir())
	defer stop()
	h.cfg.LauncherRunsReplicas = true
	poolOn(t, h, "node-a", "192.0.2.1")
	ports := func(volume string) lifecycle.PlacementSlotIntent {
		t.Helper()
		if _, err := lc.CreateVolume(ctx, createReq(volume)); err != nil {
			t.Fatal(err)
		}
		if _, err := h.RunLifecycleProductTick(); err != nil {
			t.Fatal(err)
		}
		if _, err := h.RunLifecycleWorkloadPlanTick(lifecycle.WorkloadPlanConfig{}); err != nil {
			t.Fatal(err)
		}
		placement, ok := h.Lifecycle().Placements.GetPlacement(volume)
		if !ok || len(placement.Slots) != 1 || placement.Slots[0].ISCSIListenPort == 0 {
			t.Fatalf("%s has no ports: %+v", volume, placement)
		}
		return placement.Slots[0]
	}
	ports("pvc-a")
	deleted := ports("pvc-b")
	if _, err := lc.DeleteVolume(ctx, &control.DeleteVolumeRequest{VolumeId: "pvc-b"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("delete: %v, want FailedPrecondition", err)
	}
	if next := ports("pvc-c"); next.ISCSIListenPort == deleted.ISCSIListenPort || next.DataAddr == deleted.DataAddr || next.CtrlAddr == deleted.CtrlAddr {
		t.Fatalf("pvc-c got %+v, and a replica of the deleted pvc-b may still run at %+v", next, deleted)
	}
	start := time.Now()
	for _, windows := range []float64{0, .6, 1.2} {
		clockAt(h, start, windows)
		if err := h.SettleVolumeDeletes(ctx, []string{"pvc-b"}, nil); err != nil {
			t.Fatal(err)
		}
	}
	if next := ports("pvc-d"); next.ISCSIListenPort != deleted.ISCSIListenPort {
		t.Fatalf("pvc-d got port %d, want %d: nothing runs there any more", next.ISCSIListenPort, deleted.ISCSIListenPort)
	}
}
