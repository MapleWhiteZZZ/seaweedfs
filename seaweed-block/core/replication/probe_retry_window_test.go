package replication

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// A replica that has just reported may not accept a connection yet. The probe
// that it refuses is repeated a second later, not at the next interval, and
// only for the peer that was named again.
func TestAPeerNamedAgainIsProbedEverySecondUntilItAnswers(t *testing.T) {
	v := volumeHarness(t, "vol1")
	var mu sync.Mutex
	var ids []string
	var at []time.Time
	probeFn := func(_ context.Context, peer *ReplicaPeer) error {
		mu.Lock()
		defer mu.Unlock()
		ids, at = append(ids, peer.target.ReplicaID), append(at, time.Now())
		if len(ids) < 3 {
			return errors.New("connection refused")
		}
		return nil
	}
	count := func() int { mu.Lock(); defer mu.Unlock(); return len(ids) }
	cfg := ProbeLoopConfig{Interval: time.Hour, MaxConcurrent: 1, CooldownBase: time.Minute, CooldownCap: time.Hour}
	if err := v.ConfigureProbeLoop(cfg, probeFn, time.Now); err != nil {
		t.Fatal(err)
	}
	if err := v.StartProbeLoop(); err != nil {
		t.Fatal(err)
	}
	r1, r2 := targetFor("r1", "127.0.0.1:1", 1, 1), targetFor("r2", "127.0.0.1:2", 1, 1)
	if err := v.UpdateReplicaSet(1, []ReplicaTarget{r1, r2}); err != nil {
		t.Fatal(err)
	}
	v.peers["r1"].Invalidate("away")
	v.peers["r2"].Invalidate("away") // not probed yet, and not named again below
	for range 4 {
		v.peers["r1"].OnProbeAttempt(time.Now(), false)
	}

	if err := v.UpdateReplicaSet(1, []ReplicaTarget{r1}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := waits.Deadline(t, t.Context(), 10*time.Second)
	defer cancel()
	if err := waits.Poll(ctx, "three probes of the peer that is named again", time.Millisecond, func(context.Context) (bool, error) {
		return count() >= 3, nil
	}); err != nil {
		t.Fatalf("%v: %d probes", err, count())
	}
	if err := waits.Poll(ctx, "the end of the retry window after a probe that answered", time.Millisecond, func(context.Context) (bool, error) {
		return !v.peers["r1"].retrying(time.Now()), nil
	}); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(ids, []string{"r1", "r1", "r1"}) {
		t.Fatalf("probed %v, want only r1", ids)
	}
	for i := 1; i < len(at); i++ {
		if gap := at[i].Sub(at[i-1]); gap < probeRetryPause {
			t.Fatalf("probe %d followed the one before after %v, want at least %v", i+1, gap, probeRetryPause)
		}
	}
}

// A replica that is named again and never answers gets at most 11 probes in the
// first 10 seconds, and then the usual pauses: 5, 10, 20, 40, 60 seconds.
func TestTheRetryWindowBoundsTheExtraProbes(t *testing.T) {
	now := time.Now()
	p := newPeerForProbeTest(t, "r1", ReplicaDegraded, 5*time.Second, time.Minute)
	for range 4 {
		p.OnProbeAttempt(now, false)
	}
	if !p.retryProbe(now) {
		t.Fatal("not retried")
	}
	if !p.retrying(now.Add(probeRetryWindow-1)) || p.retrying(now.Add(probeRetryWindow)) {
		t.Fatalf("the retry window is not %v", probeRetryWindow)
	}
	var probedAt []int
	for d := time.Duration(0); d <= 200*time.Second; d += 100 * time.Millisecond {
		if p.ProbeIfDegraded(now.Add(d)) {
			probedAt = append(probedAt, int(d/time.Second))
			p.OnProbeAttempt(now.Add(d), false)
		}
	}
	if want := []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 15, 25, 45, 85, 145}; !slices.Equal(probedAt, want) {
		t.Fatalf("probed at seconds %v, want %v", probedAt, want)
	}
}
