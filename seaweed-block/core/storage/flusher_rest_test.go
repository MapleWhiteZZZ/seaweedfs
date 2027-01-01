package storage

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// restRun is a store whose flusher cycles take a set time of the test's clock.
type restRun struct {
	s      *WALStore
	mu     sync.Mutex
	cost   time.Duration
	starts []time.Time // of the cycles
}

// pass lets d of the clock of a synctest bubble go by.
func pass(d time.Duration) {
	timer := time.NewTimer(d)
	<-timer.C
}

const restWAL = 1 << 20

func newRestRun(t *testing.T, cost time.Duration) *restRun {
	t.Helper()
	s, err := createMappedWALStoreV3ForTest(filepath.Join(t.TempDir(), "vol"), 1024, 4096, restWAL, WModeLagged, 4)
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	r := &restRun{s: s, cost: cost}
	s.flusher = newFlusher(s, flusherConfig{})
	s.flusher.beforeSnapshotForTest = func() {
		r.mu.Lock()
		r.starts = append(r.starts, time.Now())
		cost := r.cost
		r.mu.Unlock()
		pass(cost) // the store holds no lock here
	}
	go s.flusher.run()
	t.Cleanup(func() { _ = s.Close() })
	return r
}

// begin forgets the cycles so far; from now on each takes cost.
func (r *restRun) begin(cost time.Duration) (from time.Time) {
	synctest.Wait()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.starts, r.cost = nil, cost
	return time.Now()
}

// since returns the starts of the cycles from there on.
func (r *restRun) since(from time.Time) (at []time.Duration) {
	synctest.Wait()
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, s := range r.starts {
		at = append(at, s.Sub(from))
	}
	return at
}

// cycles lets the flusher run for d.
func (r *restRun) cycles(d time.Duration) []time.Duration {
	from := r.begin(r.cost)
	pass(d)
	return r.since(from)
}

// until waits, 10 s of the clock at most, and returns how long it took.
func until(t *testing.T, what string, cond func() bool) time.Duration {
	t.Helper()
	from := time.Now()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := waits.Poll(ctx, what, time.Millisecond, func(context.Context) (bool, error) {
		synctest.Wait()
		return cond(), nil
	}); err != nil {
		t.Fatal(err)
	}
	return time.Since(from)
}

func (r *restRun) write(t *testing.T, lba uint32) uint64 {
	t.Helper()
	lsn, err := r.s.Write(lba, blk(byte(lba+1)))
	if err != nil {
		t.Fatal(err)
	}
	return lsn
}

func (r *restRun) sync(t *testing.T) {
	t.Helper()
	if _, err := r.s.Sync(); err != nil {
		t.Fatal(err)
	}
}

// The ticks come each 100 ms. A cycle that takes less than 30 ms starts at each
// of them, one of 30 ms at each third one, and one of 300 ms waits for the
// longest rest, not for 2.1 s.
func TestFlusherRest_TicksLeaveASlowDiskAlone(t *testing.T) {
	for _, c := range []struct {
		cost, every time.Duration
	}{
		{0, 100 * time.Millisecond},
		{time.Millisecond, 100 * time.Millisecond},
		{29 * time.Millisecond, 100 * time.Millisecond},
		{30 * time.Millisecond, 300 * time.Millisecond},
		{40 * time.Millisecond, 400 * time.Millisecond},
		{300 * time.Millisecond, 800 * time.Millisecond},
	} {
		t.Run(c.cost.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newRestRun(t, c.cost)
				at := r.cycles(8 * time.Second)
				if n := int(8 * time.Second / c.every); len(at) < n-1 || len(at) > n+1 {
					t.Fatalf("%d cycles in 8 s, want about %d: %v", len(at), n, at)
				}
				for i := 1; i < len(at); i++ {
					if got := at[i] - at[i-1]; got != c.every {
						t.Fatalf("cycle %d starts %v after the one before, want %v: %v", i, got, c.every, at)
					}
				}
			})
		})
	}
}

// Below an eighth of the log a slow cycle rests. The write that reaches the
// eighth ends that: each tick starts a cycle again.
func TestFlusherRest_ALogAnEighthFullEndsIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRestRun(t, 40*time.Millisecond)
		// Without a Sync no cycle may drain these writes: the log stays as full.
		lba := uint32(0)
		for ; (float64(r.s.v3.w.head)+2*4200)/restWAL < 0.125; lba++ {
			r.write(t, lba)
		}
		if used := r.s.walUsedFraction(); used < 0.11 || used >= 0.125 {
			t.Fatalf("the log is used to %.3f, want just below an eighth", used)
		}
		if at := r.cycles(4 * time.Second); len(at) < 9 || len(at) > 11 {
			t.Fatalf("below an eighth: %d cycles in 4 s, want about 10: %v", len(at), at)
		}
		for ; r.s.walUsedFraction() < 0.125; lba++ {
			r.write(t, lba)
		}
		if at := r.cycles(4 * time.Second); len(at) < 39 || len(at) > 41 {
			t.Fatalf("from an eighth on: %d cycles in 4 s, want about 40: %v", len(at), at)
		}
	})
}

// A wake-up, the next cycle of a pass and the flush of a stop do not wait.
func TestFlusherRest_OnlyTicksWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const cost = 60 * time.Millisecond
		r := newRestRun(t, cost)
		until(t, "a cycle", func() bool { return len(r.since(time.Time{})) > 0 })
		pass(cost) // that cycle has ended, and its rest has begun

		// Less than an eighth of the log, and still two cycles or more, back to back.
		for lba := uint32(0); lba < 3*restWAL/32/4096; lba++ {
			r.write(t, lba)
		}
		r.sync(t)
		from := r.begin(cost)
		r.s.flusher.Notify()
		until(t, "the end of the pass", func() bool { return r.s.dm.len() == 0 })
		at := r.since(from)
		if len(at) < 2 {
			t.Fatalf("%d cycles for three parts in 32 of the log", len(at))
		}
		for i, got := range at {
			if want := time.Duration(i) * cost; got != want {
				t.Fatalf("cycle %d starts %v after the wake-up, want %v", i, got, want)
			}
		}

		lsn := r.write(t, 0)
		r.sync(t)
		from = r.begin(0) // what is left is the time it waits
		if err := r.s.flusher.Stop(); err != nil {
			t.Fatal(err)
		}
		if waited := time.Since(from); waited != 0 || r.s.CheckpointLSN() < lsn {
			t.Fatalf("the stop waited %v, checkpoint %d, want %d", waited, r.s.CheckpointLSN(), lsn)
		}
	})
}

// The worst time for the last write of a volume is just after a cycle took its
// snapshot: it waits for the rest of that cycle, for the rest after it and for
// the next cycle. Where a cycle takes 200 ms, that is still within a second.
func TestFlusherRest_TheLastWriteIsCheckpointedWithinASecond(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRestRun(t, 0)
		took := make(chan struct{}, 64)
		r.s.flusher.afterSnapshotForTest = func() {
			took <- struct{}{}
			pass(200 * time.Millisecond) // the extent writes and the fsyncs
		}
		r.write(t, 1)
		r.sync(t)
		<-took
		lsn := r.write(t, 2)
		r.sync(t)
		if d := until(t, "the checkpoint of the last write", func() bool { return r.s.CheckpointLSN() >= lsn }); d > time.Second {
			t.Fatalf("the last write was checkpointed after %v, want within 1s", d)
		}
	})
}
