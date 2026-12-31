package volume

import (
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/replication"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/buildinfo"
	"github.com/seaweedfs/seaweed-block/internal/promtext"
)

// ServeMetrics answers GET /metrics, and nothing else, on ln until Close. Other
// hosts may reach ln, unlike the status listener.
func (s *StatusServer) ServeMetrics(ln net.Listener) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.metricsSrv = promtext.Serve(ln, s.answerMetrics)
}

func (s *StatusServer) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if s.observerAllowed(w, r) {
		s.answerMetrics(w, r)
	}
}

// answerMetrics tells the numbers of this process's one volume, in the text
// format of Prometheus. A volume parameter is not needed; one that names another
// volume is refused. A scrape waits for no slow disk and no slow replica: the
// numbers are atomic counters, or are left out of it (ReplicationVolume.Health).
func (s *StatusServer) answerMetrics(w http.ResponseWriter, r *http.Request) {
	p := s.view.Projection()
	id := p.VolumeID
	if asked := r.URL.Query().Get("volume"); asked != "" && asked != id {
		http.NotFound(w, r)
		return
	}
	s.mu.Lock()
	src, peers, pending := s.durableSource, s.peerSource, s.nvmePending
	s.mu.Unlock()
	var m promtext.Writer
	s.writeVolumeMetrics(&m, p, src != nil && !pending && src.AdmitsIO(id) == nil)
	if p.Healthy && peers != nil {
		if h, ok := peers.Health(); ok {
			writeReplicaMetrics(&m, id, h)
		}
	}
	if open, ok := src.(interface {
		Backend(string) *durable.StorageBackend
	}); ok {
		if b := open.Backend(id); b != nil {
			writeIOMetrics(&m, id, b.IOStatus())
		}
	}
	if st, ok := walHoldStatus(src, id); ok {
		writeWALHoldMetrics(&m, id, st)
	}
	if disk, ok := src.(interface {
		LocalSpace(string) (durable.LocalSpace, error)
	}); ok {
		if space := s.space.get(func() (durable.LocalSpace, error) { return disk.LocalSpace(id) }); space != nil {
			writeSpaceMetrics(&m, id, s.serverID(), *space)
		}
	}
	w.Header().Set("Content-Type", promtext.ContentType)
	_, _ = w.Write(m.Bytes())
}

// observerAllowed is the access rule of the routes that only read numbers.
func (s *StatusServer) observerAllowed(w http.ResponseWriter, r *http.Request) bool {
	if r.Method != http.MethodGet {
		http.Error(w, "metrics requires GET", http.StatusMethodNotAllowed)
		return false
	}
	if !s.externalAccessAllowed() && !isLoopbackRemote(r.RemoteAddr) {
		http.Error(w, "metrics restricted to loopback", http.StatusForbidden)
		return false
	}
	return true
}

func (s *StatusServer) serverID() string {
	if host, ok := s.view.probe.(*Host); ok && host != nil {
		return host.cfg.ServerID
	}
	return ""
}

func (s *StatusServer) writeVolumeMetrics(m *promtext.Writer, p frontend.Projection, serving bool) {
	m.Metric("swblock_volume_info", promtext.Gauge, "1. The labels say which replica of the volume this process has, and its build.")
	m.Value("swblock_volume_info", 1, "volume", p.VolumeID, "replica", p.ReplicaID, "server", s.serverID(), "revision", buildinfo.Revision())
	m.Metric("swblock_volume_serving", promtext.Gauge, "1 while this process is the primary and answers the hosts.")
	m.Flag("swblock_volume_serving", serving, "volume", p.VolumeID)
	m.Metric("swblock_volume_epoch", promtext.Gauge, "The epoch of the assignment that this process has.")
	m.Value("swblock_volume_epoch", float64(p.Epoch), "volume", p.VolumeID)
}

func writeReplicaMetrics(m *promtext.Writer, id string, h replication.VolumeHealth) {
	for _, v := range []struct {
		name, help string
		value      int
	}{
		{"swblock_volume_replicas", "Replicas of the volume, that of the primary included.", h.Replicas},
		{"swblock_volume_replicas_in_sync", "Replicas that count toward the acknowledgement of a write.", h.InSync},
		{"swblock_volume_replicas_required", "Replicas that must have a write before it is acknowledged.", h.Required},
	} {
		m.Metric(v.name, promtext.Gauge, v.help)
		m.Value(v.name, float64(v.value), "volume", id)
	}
	const state, behind = "swblock_replica_state", "swblock_replica_behind_records"
	m.Metric(state, promtext.Gauge, "1 for the state that a replica other than the primary is in.")
	for _, p := range h.Peers {
		for _, st := range []replication.ReplicaState{replication.ReplicaHealthy, replication.ReplicaDegraded, replication.ReplicaCatchingUp, replication.ReplicaNeedsRebuild} {
			m.Flag(state, p.State == st, "volume", id, "replica", p.ReplicaID, "state", st.String())
		}
	}
	m.Metric(behind, promtext.Gauge, "Log records, of one block each, that a flush has covered and that the replica has not said are on its disk.")
	for _, p := range h.Peers {
		if p.Answered {
			m.Value(behind, float64(p.Behind), "volume", id, "replica", p.ReplicaID)
		}
	}
	const sent, size = "swblock_replica_rebuild_sent_bytes", "swblock_replica_rebuild_size_bytes"
	m.Metric(sent, promtext.Gauge, "Bytes that the rebuild of the replica has sent so far. Only while one runs.")
	for _, p := range h.Peers {
		if p.RebuildSize > 0 {
			m.Value(sent, float64(p.RebuildSent), "volume", id, "replica", p.ReplicaID)
		}
	}
	m.Metric(size, promtext.Gauge, "Bytes that the rebuild sends in all.")
	for _, p := range h.Peers {
		if p.RebuildSize > 0 {
			m.Value(size, float64(p.RebuildSize), "volume", id, "replica", p.ReplicaID)
		}
	}
}

func writeIOMetrics(m *promtext.Writer, id string, io durable.IOStatus) {
	type op struct {
		name string
		durable.IOOpStatus
	}
	ops := []op{{"read", io.Read}, {"write", io.Write}, {"flush", io.Flush}}
	if io.Discard != nil {
		ops = append(ops, op{"discard", *io.Discard})
	}
	const seconds, bytes, errors, now = "swblock_io_duration_seconds", "swblock_io_bytes_total", "swblock_io_errors_total", "swblock_io_in_progress"
	m.Metric(seconds, promtext.Histogram, "How long the requests of the hosts took, of those that succeeded.")
	for _, o := range ops {
		m.Latency(seconds, o.Latency, "volume", id, "op", o.name)
	}
	m.Metric(bytes, promtext.Counter, "Bytes that the hosts read and wrote.")
	for _, o := range ops[:2] {
		m.Value(bytes, float64(o.Bytes), "volume", id, "op", o.name)
	}
	m.Metric(errors, promtext.Counter, "Requests that ended in an error. retryable: the host repeats it, or takes it to another path; permanent: the guest sees it. Through ublk and NVMe/RDMA the guest sees both.")
	for _, o := range ops {
		m.Value(errors, float64(o.Retryable), "volume", id, "op", o.name, "class", "retryable")
		m.Value(errors, float64(o.Permanent), "volume", id, "op", o.name, "class", "permanent")
	}
	m.Metric(now, promtext.Gauge, "Requests that have not ended yet.")
	for _, o := range ops {
		m.Value(now, float64(o.InProgress), "volume", id, "op", o.name)
	}
}

func writeWALHoldMetrics(m *promtext.Writer, id string, st storage.WALHoldStatus) {
	m.Metric("swblock_wal_reclaim_degraded", promtext.Gauge, "1 after a write gave up waiting for log space, until some is freed.")
	m.Flag("swblock_wal_reclaim_degraded", st.Degraded, "volume", id)
	for _, v := range []struct {
		name, kind, help string
		value            float64
	}{
		{"swblock_wal_used_bytes", promtext.Gauge, "Log space in use.", float64(st.UsedBytes)},
		{"swblock_wal_size_bytes", promtext.Gauge, "Size of the log.", float64(st.SizeBytes)},
		{"swblock_wal_reclaimed_bytes_total", promtext.Counter, "Log bytes freed for new writes.", float64(st.ReclaimedBytes)},
		{"swblock_wal_extent_bytes_total", promtext.Counter, "Bytes copied from the log to the data area.", float64(st.ExtentBytes)},
		{"swblock_wal_hold_active", promtext.Gauge, "Writes that wait for log space now.", float64(st.ActiveWaiters)},
		{"swblock_wal_hold_commands_total", promtext.Counter, "Writes that had to wait for log space.", float64(st.Commands)},
		{"swblock_wal_reclaim_stalled_total", promtext.Counter, "Writes given up because no log space was freed for five seconds.", float64(st.StallAnswers)},
		{"swblock_wal_hold_cap_total", promtext.Counter, "Writes given up at the limit of their wait.", float64(st.CapAnswers)},
		{"swblock_wal_hold_wait_nanoseconds_total", promtext.Counter, "Time that writes have waited for log space.", float64(st.WaitNanos)},
	} {
		m.Metric(v.name, v.kind, v.help)
		m.Value(v.name, v.value, "volume", id)
	}
}

// spaceProbe asks for the room on the disk. A file system may not answer while
// its disk hangs: one question at a time is open, and a scrape waits for it
// some milliseconds, or has the answer to the one before.
type spaceProbe struct {
	asking atomic.Bool
	last   atomic.Pointer[durable.LocalSpace] // nil: none, or the last question failed
}

func (p *spaceProbe) get(ask func() (durable.LocalSpace, error)) *durable.LocalSpace {
	if p.asking.CompareAndSwap(false, true) {
		done := make(chan struct{})
		go func() {
			defer close(done)
			defer p.asking.Store(false)
			if space, err := ask(); err == nil {
				p.last.Store(&space)
			} else {
				p.last.Store(nil)
			}
		}()
		select {
		case <-done:
		case <-time.After(20 * time.Millisecond):
		}
	}
	return p.last.Load()
}

func writeSpaceMetrics(m *promtext.Writer, id, server string, space durable.LocalSpace) {
	for _, v := range []struct {
		name, help string
		value      int64
	}{
		{"swblock_disk_free_bytes", "Free space on the file system that has the store of the volume.", space.Free},
		{"swblock_disk_size_bytes", "Size of that file system.", space.Size},
		{"swblock_disk_growth_bytes", "What the store can still take of it: a block takes no space before it is written.", space.Growth},
	} {
		m.Metric(v.name, promtext.Gauge, v.help)
		m.Value(v.name, float64(v.value), "volume", id, "server", server)
	}
}
