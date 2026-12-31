package master

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/ops"
	"github.com/seaweedfs/seaweed-block/internal/buildinfo"
	"github.com/seaweedfs/seaweed-block/internal/promtext"
	"github.com/seaweedfs/seaweed-block/internal/testutil/promtest"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

func scrapeMaster(t *testing.T, h *Host) map[string]float64 {
	t.Helper()
	w := httptest.NewRecorder()
	h.statusHandler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("GET /metrics: %d %s", w.Code, w.Body)
	}
	return promtest.Read(t, w.Body)
}

func TestMetricsTellTheVolumesAndServers(t *testing.T) {
	h := newTestMasterWithControllerConfig(t, t.TempDir(), authority.TopologyControllerConfig{ExpectedSlotsPerVolume: 3})
	defer closeTestMaster(t, h)
	if got := scrapeMaster(t, h); len(got) != 1 || got[`swblock_master_info{revision="`+buildinfo.Revision()+`"}`] != 1 {
		t.Errorf("before there is a server or a volume: %v", got)
	}
	seedObservationSnapshotVolume(t, h)
	seedRF3PlacementForServers(t, h, "pvc-a", "node-a", "node-b", "node-c")
	begun := float64(time.Now().Add(-time.Second).Unix())
	ingestObservationSnapshotRF3(t, h, true, true, true)
	if _, err := h.RunLifecycleProductTick(); err != nil {
		t.Fatal(err)
	}
	line := waitAuthorityLine(t, h.Publisher(), "pvc-a")

	expect := func(when string, want map[string]float64) {
		t.Helper()
		got := scrapeMaster(t, h)
		for series, v := range want {
			if had, ok := got[series]; !ok || had != v {
				t.Errorf("%s: %s = %v (there: %v), want %v", when, series, had, ok, v)
			}
		}
		for _, series := range []string{
			`swblock_master_server_last_heartbeat_timestamp_seconds{server="node-a"}`,
			`swblock_master_volume_assigned_timestamp_seconds{volume="pvc-a"}`,
		} {
			if at := got[series]; at < begun || at > begun+600 {
				t.Errorf("%s: %s = %v, want a time shortly after %v", when, series, at, begun)
			}
		}
	}
	server := map[string]string{"r1": "node-a", "r2": "node-b", "r3": "node-c"}[line.ReplicaID]
	expect("all replicas are ready", map[string]float64{
		`swblock_master_volume_status{volume="pvc-a",status="ok",reason=""}`:                                          1,
		`swblock_master_volume_primary_info{volume="pvc-a",replica="` + line.ReplicaID + `",server="` + server + `"}`: 1,
		`swblock_master_volume_primary_ready{volume="pvc-a"}`:                                                         1,
		`swblock_master_volume_replicas_ready{volume="pvc-a"}`:                                                        3,
		`swblock_master_volume_replicas_desired{volume="pvc-a"}`:                                                      3,
		`swblock_master_assignments_total{volume="pvc-a",cause="first"}`:                                              1,
		`swblock_master_assignments_total{volume="pvc-a",cause="failover"}`:                                           0,
		`swblock_master_server_replicas{server="node-a"}`:                                                             1,
	})
	ingestObservationSnapshotReplica(t, h, line.ReplicaID, false)
	expect("the primary is not ready", map[string]float64{
		`swblock_master_volume_status{volume="pvc-a",status="degraded",reason="no_promotion_ready_candidate"}`: 1,
		`swblock_master_volume_primary_ready{volume="pvc-a"}`:                                                  0,
		`swblock_master_volume_replicas_ready{volume="pvc-a"}`:                                                 2,
	})
}

func TestMetricsMissNoReplicaOfAStoppedVolume(t *testing.T) {
	var m promtext.Writer
	writeVolumeMetrics(&m, []ops.VolumeEvidence{
		{VolumeID: "stopped", Status: ops.ObservationStatusStopped, DesiredReplicas: 1, PrimaryReplica: "r1"},
		{VolumeID: "deleting", Status: ops.ObservationStatusDeleting},
		{VolumeID: "none", Status: ops.ObservationStatusDegraded, DesiredReplicas: 1, Replicas: []ops.ReplicaEvidence{{ReplicaID: "r1", Observed: true, CandidateReady: true}}},
	})
	got := promtest.Read(t, &m)
	for _, volume := range []string{"stopped", "deleting"} {
		for _, name := range []string{"primary_ready", "replicas_ready", "replicas_desired"} {
			if v, ok := got[`swblock_master_volume_`+name+`{volume="`+volume+`"}`]; ok {
				t.Errorf("%s of a volume that is %s: %v", name, volume, v)
			}
		}
	}
	if v, ok := got[`swblock_master_volume_primary_ready{volume="none"}`]; !ok || v != 0 {
		t.Errorf("a volume without a primary has one that is ready: %v, %v", v, ok)
	}
	if v := got[`swblock_master_volume_replicas_ready{volume="none"}`]; v != 1 {
		t.Errorf("its ready replicas: %v, want 1", v)
	}
}

func TestAssignmentsAreCountedByCause(t *testing.T) {
	var a assignments
	evidence := func(kind adapter.PrimaryKind, basis adapter.PromotionBasis) authority.AssignmentAsk {
		return authority.AssignmentAsk{Intent: authority.IntentReassign, Evidence: adapter.PrimaryEvidence{Kind: kind, Basis: basis}}
	}
	for _, c := range []struct {
		ask  authority.AssignmentAsk
		want string
	}{
		{authority.AssignmentAsk{Intent: authority.IntentBind}, "first"},
		{authority.AssignmentAsk{Intent: authority.IntentRefreshEndpoint}, "renewed"},
		{evidence(adapter.PrimaryKindPromotion, adapter.BasisHeal), "renewed"},
		{evidence(adapter.PrimaryKindPromotion, adapter.BasisFenced), "failover"},
		{evidence(adapter.PrimaryKindPromotion, adapter.BasisPlanned), "planned"},
		{evidence(adapter.PrimaryKindForced, adapter.BasisNone), "forced"},
	} {
		if got := assignmentCause(c.ask); got != c.want || !slices.Contains(assignmentCauses, got) {
			t.Errorf("%+v: cause %q, want %q, one of %q", c.ask, got, c.want, assignmentCauses)
		}
	}
	a.note("v1", "first", time.Unix(10, 0))
	a.note("v1", "failover", time.Unix(20, 0))
	a.note("v1", "failover", time.Unix(30, 500e6))
	a.note("v2", "first", time.Unix(40, 0))
	a.note("v4", "first", time.Unix(60, 0)) // it was made while the volumes were being listed
	read := func(volumes ...string) map[string]float64 {
		var m promtext.Writer
		var v []ops.VolumeEvidence
		for _, id := range volumes {
			v = append(v, ops.VolumeEvidence{VolumeID: id})
		}
		a.write(&m, v, time.Unix(50, 0))
		return promtest.Read(t, &m)
	}
	got := read("v1", "v3")
	for series, want := range map[string]float64{
		`swblock_master_assignments_total{volume="v1",cause="first"}`:    1,
		`swblock_master_assignments_total{volume="v1",cause="failover"}`: 2,
		`swblock_master_assignments_total{volume="v1",cause="planned"}`:  0,
		`swblock_master_assignments_total{volume="v3",cause="failover"}`: 0, // so that the first one shows as an increase
		`swblock_master_volume_assigned_timestamp_seconds{volume="v1"}`:  30.5,
	} {
		if v, ok := got[series]; !ok || v != want {
			t.Errorf("%s = %v (there: %v), want %v", series, v, ok, want)
		}
	}
	if len(got) != 2*len(assignmentCauses)+1 {
		t.Errorf("v1 and v3 have %d series: %v", len(got), got)
	}
	got = read("v1", "v2", "v4")
	if v := got[`swblock_master_assignments_total{volume="v2",cause="first"}`]; v != 0 {
		t.Errorf("v2 was gone, and its name came back: %v assignments", v)
	}
	if v := got[`swblock_master_assignments_total{volume="v4",cause="first"}`]; v != 1 {
		t.Errorf("v4 was not in the list because it is newer: %v assignments, want 1", v)
	}
}

func TestAScrapeDoesNotQueueBehindAnother(t *testing.T) {
	h := newTestMaster(t, "")
	defer closeTestMaster(t, h)
	h.scraping.Lock()
	w := httptest.NewRecorder()
	h.statusHandler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	h.scraping.Unlock()
	if w.Code != http.StatusServiceUnavailable {
		t.Errorf("while another scrape waits: %d", w.Code)
	}
	scrapeMaster(t, h)
}

// Other hosts may ask the metrics listener, and get nothing but the metrics.
func TestTheMetricsListenerTellsNothingElse(t *testing.T) {
	h := newTestMaster(t, "")
	ln := waits.Listen(t)
	h.ServeMetrics(ln)
	for path, want := range map[string]int{"/metrics": http.StatusOK, "/status/workspace-lease": http.StatusNotFound} {
		a, err := http.Get("http://" + ln.Addr().String() + path)
		if err != nil {
			t.Fatal(err)
		}
		_ = a.Body.Close()
		if a.StatusCode != want {
			t.Errorf("GET %s: %d, want %d", path, a.StatusCode, want)
		}
	}
	closeTestMaster(t, h)
	if a, err := http.Get("http://" + ln.Addr().String() + "/metrics"); err == nil {
		_ = a.Body.Close()
		t.Error("the metrics listener outlives the master")
	}
}
