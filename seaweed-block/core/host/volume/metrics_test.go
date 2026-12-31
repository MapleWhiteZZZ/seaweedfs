package volume

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/engine"
	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/replication"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/storage/memorywal"
	"github.com/seaweedfs/seaweed-block/internal/promtext"
	"github.com/seaweedfs/seaweed-block/internal/testutil/promtest"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// openVolumeSource is a provider with one open volume whose locks are held: a
// question that needs them panics (atomicOnlyHoldSource).
type openVolumeSource struct {
	atomicOnlyHoldSource
	backend *durable.StorageBackend
}

func (s openVolumeSource) Backend(id string) *durable.StorageBackend {
	if id != s.backend.Identity().VolumeID {
		return nil
	}
	return s.backend
}

func (s openVolumeSource) AdmitsIO(string) error { return s.backend.AdmitsIO() }

// scrape gets path as Prometheus does.
func scrape(t *testing.T, s *StatusServer, path string) map[string]float64 {
	t.Helper()
	r := httptest.NewRequest("GET", path, nil)
	r.RemoteAddr = "127.0.0.1:9000"
	w := httptest.NewRecorder()
	s.handleMetrics(w, r)
	if w.Code != http.StatusOK || w.Header().Get("Content-Type") != "text/plain; version=0.0.4; charset=utf-8" {
		t.Fatalf("GET %s: %d %s: %s", path, w.Code, w.Header().Get("Content-Type"), w.Body)
	}
	return promtest.Read(t, w.Body)
}

func TestMetricsTellTheIOOfTheVolume(t *testing.T) {
	view := NewAdapterProjectionView(stubProjector{p: engine.ReplicaProjection{Mode: engine.ModeHealthy, Epoch: 1, EndpointVersion: 1}}, "v1", "r1", stubProbe{})
	b := durable.NewStorageBackend(memorywal.NewStore(16, 4096), view, frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1})
	b.SetOperational(true, "test")
	s := NewStatusServer(view)
	if got := scrape(t, s, "/metrics"); len(got) != 3 || got[`swblock_volume_serving{volume="v1"}`] != 0 {
		t.Errorf("before the volume is open: %v; want its info, its epoch and that it does not serve", got)
	}
	s.SetDurableStatusSource(openVolumeSource{backend: b, atomicOnlyHoldSource: atomicOnlyHoldSource{holdMetricsSource{holds: map[string]storage.WALHoldStatus{"v1": {Commands: 3}}}}})

	ctx := context.Background()
	if _, err := b.Write(ctx, 0, make([]byte, 8192)); err != nil {
		t.Fatal(err)
	}
	if err := b.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	b.SetOperational(false, "test")
	if _, err := b.Read(ctx, 0, make([]byte, 4096)); err == nil {
		t.Fatal("a volume that is not ready answered a read")
	}

	got := scrape(t, s, "/metrics")
	for series, want := range map[string]float64{
		`swblock_io_duration_seconds_count{volume="v1",op="write"}`:            1,
		`swblock_io_duration_seconds_bucket{volume="v1",op="write",le="+Inf"}`: 1,
		`swblock_io_duration_seconds_count{volume="v1",op="flush"}`:            1,
		`swblock_io_duration_seconds_count{volume="v1",op="read"}`:             0,
		`swblock_io_bytes_total{volume="v1",op="write"}`:                       8192,
		`swblock_io_bytes_total{volume="v1",op="read"}`:                        0,
		`swblock_io_errors_total{volume="v1",op="read",class="retryable"}`:     1,
		`swblock_io_errors_total{volume="v1",op="read",class="permanent"}`:     0,
		`swblock_io_errors_total{volume="v1",op="write",class="retryable"}`:    0,
		`swblock_io_in_progress{volume="v1",op="read"}`:                        0,
		`swblock_wal_hold_commands_total{volume="v1"}`:                         3,
		`swblock_wal_reclaim_degraded{volume="v1"}`:                            0,
	} {
		if v, ok := got[series]; !ok || v != want {
			t.Errorf("%s = %v (there: %v), want %v", series, v, ok, want)
		}
	}
	if took := got[`swblock_io_duration_seconds_sum{volume="v1",op="write"}`]; took <= 0 || took > 60 {
		t.Errorf("the write took %v seconds", took)
	}
	for series := range got {
		if strings.Contains(series, `"discard"`) {
			t.Errorf("%s: the volume takes no discards", series)
		}
	}
	if named := scrape(t, s, "/metrics?volume=v1"); len(named) != len(got) {
		t.Errorf("%d lines with the volume named, %d without", len(named), len(got))
	}
}

// Other hosts may ask the metrics listener, and get nothing but the metrics.
func TestOnlyTheMetricsAreForOtherHosts(t *testing.T) {
	s := NewStatusServer(NewAdapterProjectionView(stubProjector{p: engine.ReplicaProjection{Mode: engine.ModeHealthy, Epoch: 1, EndpointVersion: 1}}, "v1", "r1", stubProbe{}))
	ln := waits.Listen(t)
	s.ServeMetrics(ln)
	r := httptest.NewRequest("GET", "/metrics", nil)
	r.RemoteAddr = "192.0.2.1:9000"
	for name, c := range map[string]struct {
		ask  http.HandlerFunc
		want int
	}{"status listener": {s.handleMetrics, http.StatusForbidden}, "metrics listener": {s.metricsSrv.Handler.ServeHTTP, http.StatusOK}} {
		w := httptest.NewRecorder()
		c.ask(w, r)
		if w.Code != c.want {
			t.Errorf("another host asks the %s: %d, want %d", name, w.Code, c.want)
		}
	}

	for path, want := range map[string]int{"/metrics": http.StatusOK, "/metrics?volume=v2": http.StatusNotFound, "/status?volume=v1": http.StatusNotFound} {
		a, err := http.Get("http://" + ln.Addr().String() + path)
		if err != nil {
			t.Fatal(err)
		}
		_ = a.Body.Close()
		if a.StatusCode != want {
			t.Errorf("GET %s on the metrics listener: %d, want %d", path, a.StatusCode, want)
		}
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if a, err := http.Get("http://" + ln.Addr().String() + "/metrics"); err == nil {
		_ = a.Body.Close()
		t.Error("the metrics listener outlives the status server")
	}
}

func TestEachIOCounterHasItsOwnSeries(t *testing.T) {
	op := func(n uint64) durable.IOOpStatus {
		o := durable.IOOpStatus{Bytes: n + 1, Retryable: n + 2, Permanent: n + 3, InProgress: n + 4}
		o.Latency.Buckets[20], o.Latency.SumNanos = n, n*1e9
		return o
	}
	discard := op(40)
	var m promtext.Writer
	writeIOMetrics(&m, "v1", durable.IOStatus{Read: op(10), Write: op(20), Flush: op(30), Discard: &discard})
	got := promtest.Read(t, &m)
	for name, first := range map[string]float64{"read": 10, "write": 20, "flush": 30, "discard": 40} {
		labels := `{volume="v1",op="` + name + `"`
		want := map[string]float64{
			"swblock_io_duration_seconds_count" + labels + "}":         first,
			"swblock_io_duration_seconds_sum" + labels + "}":           first,
			"swblock_io_errors_total" + labels + `,class="retryable"}`: first + 2,
			"swblock_io_errors_total" + labels + `,class="permanent"}`: first + 3,
			"swblock_io_in_progress" + labels + "}":                    first + 4,
		}
		bytes := "swblock_io_bytes_total" + labels + "}"
		if name == "read" || name == "write" {
			want[bytes] = first + 1
		} else if _, there := got[bytes]; there {
			t.Errorf("%s: a %s moves no bytes of the guest", bytes, name)
		}
		for series, v := range want {
			if got[series] != v {
				t.Errorf("%s = %v, want %v", series, got[series], v)
			}
		}
	}
}

func TestMetricsTellTheReplicasOfThePrimary(t *testing.T) {
	view := NewAdapterProjectionView(stubProjector{p: engine.ReplicaProjection{Mode: engine.ModeHealthy, Epoch: 7, EndpointVersion: 1}}, "v1", "r1", stubProbe{})
	s := NewStatusServer(view)
	b := durable.NewStorageBackend(memorywal.NewStore(16, 4096), view, frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 7, EndpointVersion: 1})
	b.SetOperational(true, "test")
	s.SetDurableStatusSource(openVolumeSource{backend: b})
	s.SetPeerStatusSource(stubPeerStatusSource{health: &replication.VolumeHealth{Replicas: 4, Required: 3, InSync: 2, Peers: []replication.PeerHealth{
		{ReplicaID: "r2", State: replication.ReplicaHealthy, InSync: true, Answered: true, Behind: 5},
		{ReplicaID: "r3", State: replication.ReplicaNeedsRebuild, Answered: true},
		{ReplicaID: "r4", State: replication.ReplicaCatchingUp, RebuildSent: 1 << 20, RebuildSize: 1 << 30},
	}}})

	got := scrape(t, s, "/metrics")
	for series, want := range map[string]float64{
		`swblock_volume_serving{volume="v1"}`:                                   1,
		`swblock_volume_epoch{volume="v1"}`:                                     7,
		`swblock_volume_replicas{volume="v1"}`:                                  4,
		`swblock_volume_replicas_required{volume="v1"}`:                         3,
		`swblock_volume_replicas_in_sync{volume="v1"}`:                          2,
		`swblock_replica_state{volume="v1",replica="r2",state="healthy"}`:       1,
		`swblock_replica_state{volume="v1",replica="r2",state="degraded"}`:      0,
		`swblock_replica_state{volume="v1",replica="r3",state="healthy"}`:       0,
		`swblock_replica_state{volume="v1",replica="r3",state="needs_rebuild"}`: 1,
		`swblock_replica_state{volume="v1",replica="r4",state="catching_up"}`:   1,
		`swblock_replica_behind_records{volume="v1",replica="r2"}`:              5,
		`swblock_replica_behind_records{volume="v1",replica="r3"}`:              0,
		`swblock_replica_rebuild_sent_bytes{volume="v1",replica="r4"}`:          1 << 20,
		`swblock_replica_rebuild_size_bytes{volume="v1",replica="r4"}`:          1 << 30,
	} {
		if v, ok := got[series]; !ok || v != want {
			t.Errorf("%s = %v (there: %v), want %v", series, v, ok, want)
		}
	}
	if v, ok := got[`swblock_replica_behind_records{volume="v1",replica="r4"}`]; ok {
		t.Errorf("r4 has not said what it has, and is %v records behind", v)
	}
	for _, name := range []string{"swblock_replica_rebuild_sent_bytes", "swblock_replica_rebuild_size_bytes"} {
		if v, ok := got[name+`{volume="v1",replica="r3"}`]; ok {
			t.Errorf("%s is %v for r3, which is not being rebuilt", name, v)
		}
	}

	b.SetOperational(false, "test")
	if got := scrape(t, s, "/metrics"); got[`swblock_volume_serving{volume="v1"}`] != 0 {
		t.Error("a volume that admits no I/O serves")
	}
	b.SetOperational(true, "test")
	s.SetNVMeListenerReady(false)
	if got := scrape(t, s, "/metrics"); got[`swblock_volume_serving{volume="v1"}`] != 0 {
		t.Error("a volume whose target does not listen yet serves")
	}
}

// A process that is not the primary keeps the replicas of the time when it was.
func TestOnlyThePrimaryTellsTheReplicas(t *testing.T) {
	health := &replication.VolumeHealth{Replicas: 2, Required: 2, InSync: 1, Peers: []replication.PeerHealth{{ReplicaID: "r2"}}}
	for _, c := range []struct {
		name    string
		mode    engine.Mode
		health  *replication.VolumeHealth
		replica bool
	}{
		{"primary", engine.ModeHealthy, health, true},
		{"a replica", engine.ModeRecovering, health, false},
		{"a change of the replicas goes on", engine.ModeHealthy, nil, false},
	} {
		s := NewStatusServer(NewAdapterProjectionView(stubProjector{p: engine.ReplicaProjection{Mode: c.mode, Epoch: 1, EndpointVersion: 1}}, "v1", "r1", stubProbe{}))
		s.SetPeerStatusSource(stubPeerStatusSource{health: c.health})
		if _, ok := scrape(t, s, "/metrics")[`swblock_volume_replicas{volume="v1"}`]; ok != c.replica {
			t.Errorf("%s: tells its replicas: %v", c.name, ok)
		}
	}
}

// localSpaceSource also knows the room on the disk.
type localSpaceSource struct {
	openVolumeSource
	ask func() (durable.LocalSpace, error)
}

func (s localSpaceSource) LocalSpace(string) (durable.LocalSpace, error) { return s.ask() }

// A file system may not answer while its disk hangs. Scrapes go on, and do not
// ask it again before it has answered.
func TestAScrapeDoesNotWaitForTheFileSystem(t *testing.T) {
	view := NewAdapterProjectionView(stubProjector{p: engine.ReplicaProjection{Mode: engine.ModeHealthy, Epoch: 1, EndpointVersion: 1}}, "v1", "r1", stubProbe{})
	b := durable.NewStorageBackend(memorywal.NewStore(16, 4096), view, frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1})
	s := NewStatusServer(view)
	type answer struct {
		space durable.LocalSpace
		err   error
	}
	var asked atomic.Int32
	answers := make(chan answer)
	t.Cleanup(func() { close(answers) })
	s.SetDurableStatusSource(localSpaceSource{openVolumeSource{backend: b}, func() (durable.LocalSpace, error) {
		asked.Add(1)
		a := <-answers
		return a.space, a.err
	}})
	const free, size, growth = `swblock_disk_free_bytes{volume="v1",server=""}`, `swblock_disk_size_bytes{volume="v1",server=""}`, `swblock_disk_growth_bytes{volume="v1",server=""}`
	expect := func(when string, questions int32, known bool) {
		t.Helper()
		got := scrape(t, s, "/metrics")
		if n := asked.Load(); n != questions {
			t.Errorf("%s: asked %d times, want %d", when, n, questions)
		}
		if _, ok := got[free]; ok != known || known && (got[free] != 1 || got[size] != 4 || got[growth] != 2) {
			t.Errorf("%s: %v of %v bytes are free (there: %v), the store takes %v more", when, got[free], got[size], ok, got[growth])
		}
	}
	reply := func(a answer) {
		t.Helper()
		answers <- a
		ctx, cancel := waits.Deadline(t, context.Background(), 5*time.Second)
		defer cancel()
		if err := waits.Poll(ctx, "the end of the question", time.Millisecond, func(context.Context) (bool, error) { return !s.space.asking.Load(), nil }); err != nil {
			t.Fatal(err)
		}
	}
	expect("the disk hangs", 1, false)
	expect("it still does", 1, false)
	reply(answer{space: durable.LocalSpace{Free: 1, Size: 4, Growth: 2}})
	expect("it has answered, and hangs again", 2, true)
	reply(answer{err: errors.New("test")})
	expect("it has failed, and hangs again", 3, false)
}
