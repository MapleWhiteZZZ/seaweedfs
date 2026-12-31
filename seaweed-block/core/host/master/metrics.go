package master

import (
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/ops"
	"github.com/seaweedfs/seaweed-block/internal/promtext"
)

// assignments counts the assignments of a primary that this process has
// published, by volume and cause.
type assignments struct {
	mu     sync.Mutex
	volume map[string]volumeAssignments
}

type volumeAssignments struct {
	last  time.Time
	cause map[string]uint64
}

func (a *assignments) note(volume, cause string, at time.Time) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.volume == nil {
		a.volume = map[string]volumeAssignments{}
	}
	v := a.volume[volume]
	if v.cause == nil {
		v.cause = map[string]uint64{}
	}
	v.cause[cause]++
	v.last = at
	a.volume[volume] = v
}

// assignmentCauses is all that assignmentCause can say.
var assignmentCauses = []string{"first", "renewed", "failover", "planned", "forced"}

// assignmentCause says why the publisher was asked for this assignment.
func assignmentCause(ask authority.AssignmentAsk) string {
	switch {
	case ask.Intent == authority.IntentBind:
		return "first"
	case ask.Intent == authority.IntentRefreshEndpoint, ask.Evidence.Basis == adapter.BasisHeal:
		return "renewed" // the primary stays the same replica
	case ask.Evidence.Kind == adapter.PrimaryKindForced:
		return "forced"
	case ask.Evidence.Basis == adapter.BasisPlanned:
		return "planned"
	}
	return "failover"
}

// ServeMetrics answers GET /metrics, and nothing else, on ln until Close. Other
// hosts may reach ln, unlike the status listener.
func (h *Host) ServeMetrics(ln net.Listener) { h.metricsHTTP = promtext.Serve(ln, h.handleMetrics) }

// handleMetrics answers GET /metrics from the evidence that the status of the
// cluster is made of. That evidence takes locks which the master holds while it
// writes a record to its disk: one scrape at a time waits for them, so that
// scrapes do not pile up behind a disk that hangs.
func (h *Host) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	for tries := 1; !h.scraping.TryLock(); tries++ {
		if tries == 50 { // half a second: two may scrape at the same moment
			http.Error(w, "the scrape before this one still waits for the master's state", http.StatusServiceUnavailable)
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	defer h.scraping.Unlock()
	var m promtext.Writer
	asked := time.Now()
	evidence := h.ObservationSnapshot(asked)
	m.Metric("swblock_master_info", promtext.Gauge, "1, also while there is no server and no volume yet. The label says the build of this process.")
	m.Value("swblock_master_info", 1, "revision", evidence.ProductRevision)
	writeNodeMetrics(&m, evidence.Nodes)
	writeVolumeMetrics(&m, evidence.Volumes)
	h.assigned.write(&m, evidence.Volumes, asked)
	w.Header().Set("Content-Type", promtext.ContentType)
	_, _ = w.Write(m.Bytes())
}

func writeNodeMetrics(m *promtext.Writer, nodes []ops.NodeEvidence) {
	const heartbeat = "swblock_master_server_last_heartbeat_timestamp_seconds"
	m.Metric(heartbeat, promtext.Gauge, "When the server last reported, or was registered if it has not since the master started.")
	for _, n := range nodes {
		if !n.LastHeartbeatAt.IsZero() {
			m.Value(heartbeat, float64(n.LastHeartbeatAt.UnixMilli())/1000, "server", n.NodeName)
		}
	}
	const replicas = "swblock_master_server_replicas"
	m.Metric(replicas, promtext.Gauge, "Replicas of volumes that are placed on the server.")
	for _, n := range nodes {
		m.Value(replicas, float64(n.ReplicaCount), "server", n.NodeName)
	}
}

func writeVolumeMetrics(m *promtext.Writer, volumes []ops.VolumeEvidence) {
	const status = "swblock_master_volume_status"
	m.Metric(status, promtext.Gauge, "1 for the status that the volume is in.")
	for _, v := range volumes {
		m.Value(status, 1, "volume", v.VolumeID, "status", v.Status, "reason", v.Reason)
	}
	const primary = "swblock_master_volume_primary_info"
	m.Metric(primary, promtext.Gauge, "1. The labels say which replica the master has made the primary, and on which server.")
	for _, v := range volumes {
		if v.PrimaryReplica != "" {
			m.Value(primary, 1, "volume", v.VolumeID, "replica", v.PrimaryReplica, "server", v.PrimaryNode)
		}
	}
	for _, g := range []struct {
		name, help string
		of         func(ops.VolumeEvidence) int
	}{
		{"swblock_master_volume_primary_ready", "1 while the volume has a primary that reports that it is ready.", readyPrimaries},
		{"swblock_master_volume_replicas_ready", "Replicas that report that they are ready: the primary, and those that could take over from it.", readyReplicas},
		{"swblock_master_volume_replicas_desired", "Replicas that the volume should have, its primary included.", func(v ops.VolumeEvidence) int { return v.DesiredReplicas }},
	} {
		m.Metric(g.name, promtext.Gauge, g.help)
		for _, v := range volumes {
			// No process serves these two, and none is missed.
			if v.Status != ops.ObservationStatusStopped && v.Status != ops.ObservationStatusDeleting {
				m.Value(g.name, float64(g.of(v)), "volume", v.VolumeID)
			}
		}
	}
}

func readyPrimaries(v ops.VolumeEvidence) int {
	if r, ok := replicaEvidenceByID(v.Replicas, v.PrimaryReplica); ok && r.CandidateReady {
		return 1
	}
	return 0
}

func readyReplicas(v ops.VolumeEvidence) (n int) {
	for _, r := range v.Replicas {
		if r.CandidateReady {
			n++
		}
	}
	return n
}

// write also forgets the volumes that are gone. The list of volumes was begun at
// since: one that has got its primary later may be missing because it is new.
func (a *assignments) write(m *promtext.Writer, volumes []ops.VolumeEvidence, since time.Time) {
	a.mu.Lock()
	defer a.mu.Unlock()
	there := make(map[string]volumeAssignments, len(volumes))
	for id, n := range a.volume {
		if n.last.After(since) {
			there[id] = n
		}
	}
	const total, last = "swblock_master_assignments_total", "swblock_master_volume_assigned_timestamp_seconds"
	m.Metric(total, promtext.Counter, "Assignments of a primary that this master has published, by their cause.")
	for _, v := range volumes {
		n := a.volume[v.VolumeID]
		if n.cause != nil {
			there[v.VolumeID] = n
		}
		for _, cause := range assignmentCauses {
			m.Value(total, float64(n.cause[cause]), "volume", v.VolumeID, "cause", cause)
		}
	}
	m.Metric(last, promtext.Gauge, "When this master has published the last of them.")
	for _, v := range volumes {
		if n, ok := there[v.VolumeID]; ok {
			m.Value(last, float64(n.last.UnixMilli())/1000, "volume", v.VolumeID)
		}
	}
	a.volume = there
}
