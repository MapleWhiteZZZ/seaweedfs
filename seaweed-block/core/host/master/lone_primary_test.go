package master

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// profiledProbe is a switchProbe of a master with an ack profile.
type profiledProbe struct {
	*switchProbe
	profile string
}

func (p profiledProbe) AckProfile() string { return p.profile }

// A primary counts its acknowledgements over itself and the replicas that its
// assignment names, and the master names no replica without a fresh heartbeat:
// the first assignment after a restart can name nobody. Under a sync profile
// the primary would then acknowledge a write that no other replica has. It
// gets the assignment once enough replicas have reported. The others are told
// who the primary is, as before.
func TestAPrimaryGetsNoAssignmentThatNamesTooFewReplicas(t *testing.T) {
	h := newBootGraceMaster(t, Config{Freshness: authority.FreshnessConfig{FreshnessWindow: 2 * time.Second}}) // no heartbeat is fresh
	defer closeTestMaster(t, h)
	ctx, cancel := waits.Deadline(t, context.Background(), 20*time.Second)
	defer cancel()
	report := func(server, replica, addr string) {
		t.Helper()
		if err := h.ingestHeartbeatRecordingHealth(authority.HeartbeatMessage{ServerID: server, SentAt: time.Now(), Reachable: true, Eligible: true,
			Slots: []authority.HeartbeatSlot{{VolumeID: "vol-rf3", ReplicaID: replica, DataAddr: addr + "1", CtrlAddr: addr + "2", Reachable: true, Eligible: true}}}); err != nil {
			t.Fatal(err)
		}
	}
	primaryUnder := func(profile string) <-chan string {
		h.SetPromotionEvidenceProvider(profiledProbe{&switchProbe{}, profile})
		return linesOf(t, h, "r1", "node-a")
	}
	next := func(lines <-chan string, want string) {
		t.Helper()
		if got, err := waits.Recv(ctx, "the assignment "+want, lines); err != nil || got != want {
			t.Fatalf("the primary got the assignment %q (%v), want %q", got, err, want)
		}
	}
	nothing := func(lines <-chan string) {
		t.Helper()
		var got string
		if err := waits.Absent(ctx, "an assignment that names too few replicas", 300*time.Millisecond, func() bool {
			select {
			case got = <-lines:
				return true
			default:
				return false
			}
		}); err != nil {
			t.Fatalf("the primary got %q: %v", got, err)
		}
	}

	next(primaryUnder("best-effort"), "r1@1/1") // it acknowledges alone by its profile

	quorum := primaryUnder("sync-quorum")
	lineOf(t, h, "r2", "node-b")("r1@1/1")
	nothing(quorum)
	report("node-c", "r3", "127.0.0.1:1930")
	next(quorum, "r1@1/1 r3")

	all := primaryUnder("sync-all")
	nothing(all)
	report("node-c", "r3", "127.0.0.1:1930")
	report("node-b", "r2", "127.0.0.1:1920")
	next(all, "r1@1/1 r2 r3")
}

// The primary waits for a majority of those that are named. That is a majority
// of the volume's replicas only if enough of them are.
func TestTooFewReplicasAreNamedForAnyReplicationFactor(t *testing.T) {
	for _, c := range []struct {
		profile          string
		replicas, enough int // enough: how many others must be named
	}{
		{"sync_quorum", 1, 0}, {"sync_quorum", 2, 1}, {"sync_quorum", 3, 1}, {"sync_quorum", 4, 3}, {"sync_quorum", 5, 3},
		{"sync_all", 1, 0}, {"sync_all", 3, 2}, {"best_effort", 3, 0}, {"", 3, 0},
	} {
		h := &Host{topo: authority.AcceptedTopology{Volumes: []authority.VolumeExpected{{VolumeID: "v", Slots: make([]authority.ExpectedSlot, c.replicas)}}}}
		for others := 0; others < c.replicas; others++ {
			fact := &control.AssignmentFact{VolumeId: "v", AckProfile: c.profile, Peers: make([]*control.ReplicaDescriptor, others)}
			if got := (&services{host: h}).namesTooFew(fact); got != (others < c.enough) {
				t.Errorf("%q with %d replicas: an assignment that names %d others is too short: %v", c.profile, c.replicas, others, got)
			}
		}
	}
}
