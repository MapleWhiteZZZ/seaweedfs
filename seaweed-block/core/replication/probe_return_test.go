package replication

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// The master sends the installed generation again when a replica reports after
// it was not heard from. The probes that failed while it was away must not keep
// the primary from it: it is probed at once, not when its backoff ends. A
// master that repeats the assignment does not repeat that.
func TestTheSameAssignmentAgainEndsTheProbeBackoffOfADegradedPeer(t *testing.T) {
	v := volumeHarness(t, "vol1")
	probeFn, probed := fakeProbeFn(t)
	cfg := ProbeLoopConfig{Interval: time.Hour, MaxConcurrent: 1, CooldownBase: time.Minute, CooldownCap: time.Hour}
	if err := v.ConfigureProbeLoop(cfg, probeFn, time.Now); err != nil {
		t.Fatal(err)
	}
	if err := v.StartProbeLoop(); err != nil {
		t.Fatal(err)
	}
	targets := []ReplicaTarget{targetFor("r1", "127.0.0.1:1", 1, 1)}
	if err := v.UpdateReplicaSet(1, targets); err != nil {
		t.Fatal(err)
	}
	peer := v.peers["r1"]
	peer.Invalidate("away")
	failFourProbes := func() {
		for range 4 {
			peer.OnProbeAttempt(time.Now(), false)
		}
	}
	failFourProbes()
	if peer.ProbeIfDegraded(time.Now()) {
		t.Fatal("no backoff after four failed probes")
	}

	if err := v.UpdateReplicaSet(1, targets); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := waits.Deadline(t, t.Context(), 5*time.Second)
	defer cancel()
	if err := waits.Poll(ctx, "the probe of the peer that is named again", time.Millisecond, func(context.Context) (bool, error) {
		return len(probed.snapshot()) == 1 && !peer.IsProbeInFlight(), nil
	}); err != nil {
		t.Fatalf("%v: probed %v", err, probed.snapshot())
	}

	// Again within the cooldown base: the backoff of later failures stands.
	failFourProbes()
	until := peer.ProbeNextEligibleAt()
	if err := v.UpdateReplicaSet(1, targets); err != nil {
		t.Fatal(err)
	}
	if got := peer.ProbeNextEligibleAt(); !got.Equal(until) {
		t.Fatalf("a second repeat moved the next probe from %v to %v", until, got)
	}
}
