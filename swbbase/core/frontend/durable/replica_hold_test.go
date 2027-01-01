package durable

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

type replicasAway struct{}

func (replicasAway) Error() string     { return "test: too few replicas" }
func (replicasAway) TransientRefusal() {}

// awayReplicas refuse every write and sync with err until back.
type awayReplicas struct {
	back  time.Time
	err   error
	asked chan struct{} // if set, gets a token for each refusal that it has room for
}

func (r *awayReplicas) AdmitWrite() error {
	if !time.Now().Before(r.back) {
		return nil
	}
	select {
	case r.asked <- struct{}{}:
	default:
	}
	return r.err
}
func (r *awayReplicas) Observe(context.Context, uint32, uint64, []byte) error { return r.AdmitWrite() }
func (r *awayReplicas) ObserveBatch(context.Context, uint32, []uint64, [][]byte) error {
	return r.AdmitWrite()
}
func (r *awayReplicas) Sync(context.Context, uint64) error { return r.AdmitWrite() }

var replicaHoldCommands = []struct {
	name   string
	blocks uint64 // what it stores
	run    func(context.Context, *StorageBackend) error
}{
	{"write", 1, func(ctx context.Context, b *StorageBackend) error {
		_, err := b.Write(ctx, 4096, make([]byte, 4096))
		return err
	}},
	{"write of several blocks", 3, func(ctx context.Context, b *StorageBackend) error {
		_, err := b.Write(ctx, 0, make([]byte, 3*4096))
		return err
	}},
	{"write of a part of a block", 1, func(ctx context.Context, b *StorageBackend) error {
		_, err := b.Write(ctx, 512, make([]byte, 512))
		return err
	}},
	{"discard", 2, func(ctx context.Context, b *StorageBackend) error {
		return b.Discard(ctx, []frontend.ByteRange{{Offset: 0, Length: 2 * 4096}})
	}},
	{"flush", 0, func(ctx context.Context, b *StorageBackend) error { return b.Sync(ctx) }},
}

// newReplicaHoldBackend: a backend of eight blocks whose replicas are o.
func newReplicaHoldBackend(t *testing.T, o WriteObserver) *StorageBackend {
	t.Helper()
	b := precopyMemoryBackend(t)
	b.discardUnit = 4096
	if err := b.SetWriteObserver(o); err != nil {
		t.Fatal(err)
	}
	b.SetWriteAckPolicy(WriteAckRequireObserverAck)
	// Below the four seconds that this in-memory store gives a write.
	b.walHold = frontend.WALHoldConfig{MaxHold: 3 * time.Second, HostIOTimeout: 8 * time.Second}
	return b
}

// INV-FE-REPLICA-HOLD-001: a command that too few replicas could acknowledge
// waits for them, for no longer than its hold, and only on a transport that lets
// it. Until then nothing of it is stored, and after that it is stored once.
func TestACommandIsHeldUntilItsReplicasAreBack(t *testing.T) {
	const ever = time.Hour
	for _, c := range []struct {
		name   string
		noHold bool          // the transport does not let it wait
		waited time.Duration // before the backend has it
		back   time.Duration
		err    error
		took   time.Duration
		done   bool // the command completes
		class  frontend.BackendErrorClass
	}{
		{name: "back in time", back: 2*time.Second + 1, err: replicasAway{}, took: 2*time.Second + replicaPoll, done: true},
		{name: "never away", err: replicasAway{}, done: true},
		{name: "away for longer", back: ever, err: replicasAway{}, took: 3 * time.Second, class: frontend.BackendErrorNotReady},
		{name: "the hold runs from the arrival", waited: time.Second, back: ever, err: replicasAway{}, took: 2 * time.Second, class: frontend.BackendErrorNotReady},
		{name: "no hold", noHold: true, back: ever, err: replicasAway{}, class: frontend.BackendErrorNotReady},
		{name: "another error", back: ever, err: errors.New("test: other"), class: frontend.BackendErrorPermanent},
		{name: "a broken store too", back: ever, err: errors.Join(replicasAway{}, storage.ErrFsyncFailed), class: frontend.BackendErrorPermanent},
	} {
		for _, command := range replicaHoldCommands {
			t.Run(c.name+"/"+command.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					start := time.Now()
					b, ctx := newReplicaHoldBackend(t, &awayReplicas{back: start.Add(c.back), err: c.err}), t.Context()
					if !c.noHold {
						ctx = frontend.WithReplicaHold(ctx, start.Add(-c.waited))
					}
					before := b.storage.NextLSN()
					err := command.run(ctx, b)
					if took := time.Since(start); took != c.took {
						t.Fatalf("it took %s, want %s", took, c.took)
					}
					if c.done != (err == nil) {
						t.Fatalf("the answer is %v, want it done: %v", err, c.done)
					}
					if err != nil && frontend.ClassifyBackendError(ctx, err) != c.class {
						t.Fatalf("class %d, want %d: %v", frontend.ClassifyBackendError(ctx, err), c.class, err)
					}
					want := uint64(0)
					if c.done {
						want = command.blocks
					}
					if stored := b.storage.NextLSN() - before; stored != want {
						t.Fatalf("%d blocks are stored, want %d", stored, want)
					}
				})
			})
		}
	}
}

// stoppingStore stops at a time of its own.
type stoppingStore struct {
	storage.LogicalStorage
	at time.Time
}

func (s stoppingStore) Stopped() error {
	if time.Now().Before(s.at) {
		return nil
	}
	return storage.ErrAppendFailed
}

// A store that stops during the hold ends it: the replicas will not help.
func TestAHeldWriteEndsWhenItsStoreStops(t *testing.T) {
	for _, command := range replicaHoldCommands {
		if command.blocks == 0 {
			continue // a flush asks the store itself
		}
		t.Run(command.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				b := newReplicaHoldBackend(t, &awayReplicas{back: start.Add(time.Hour), err: replicasAway{}})
				b.storage = stoppingStore{b.storage, start.Add(time.Second)}
				ctx := frontend.WithReplicaHold(t.Context(), start)
				err := command.run(ctx, b)
				if took := time.Since(start); took != time.Second || frontend.ClassifyBackendError(ctx, err) != frontend.BackendErrorPermanent {
					t.Fatalf("after %s: %v; want the permanent fault of the store after 1s", took, err)
				}
			})
		})
	}
}

// silentReplicas refuse the first sync and leave the next without an answer.
type silentReplicas struct{ asked int }

func (*silentReplicas) Observe(context.Context, uint32, uint64, []byte) error { return nil }
func (r *silentReplicas) Sync(ctx context.Context, _ uint64) error {
	if r.asked++; r.asked == 1 {
		return replicasAway{}
	}
	<-ctx.Done()
	return ctx.Err()
}

// An answer that the end of the hold cuts short does not hide why the flush was
// held.
func TestTheHoldEndsTheLastSync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newReplicaHoldBackend(t, &silentReplicas{})
		start := time.Now()
		err := b.Sync(frontend.WithReplicaHold(t.Context(), start))
		if took := time.Since(start); took != 3*time.Second || !errors.As(err, new(replicasAway)) {
			t.Fatalf("after %s: %v; want the refusal of the replicas after 3s", took, err)
		}
	})
}

// A lost connection, a stop, and an assignment that this backend does not have
// end the hold well before its time, and a stop does not wait for it. This is in
// real time: a stop waits for a lock, and the clock of a bubble stands still then.
func TestAHeldCommandEndsWithItsConnectionOrBackend(t *testing.T) {
	for _, c := range []struct {
		name string
		end  func(*StorageBackend, context.CancelFunc) error
		want error
	}{
		{"connection lost", func(_ *StorageBackend, cancel context.CancelFunc) error { cancel(); return nil }, replicasAway{}},
		{"stopped", func(b *StorageBackend, _ context.CancelFunc) error { return b.StopIO(context.Background(), "test") }, frontend.ErrNotReady},
		{"closed", func(b *StorageBackend, _ context.CancelFunc) error { return b.Close() }, frontend.ErrBackendClosed},
		{"another epoch", func(b *StorageBackend, _ context.CancelFunc) error {
			if !b.SetIdentity(frontend.Identity{VolumeID: "v", ReplicaID: "r", Epoch: 2, EndpointVersion: 1}) {
				return errors.New("the identity is refused")
			}
			return nil
		}, frontend.ErrStalePrimary},
	} {
		for _, command := range replicaHoldCommands {
			t.Run(c.name+"/"+command.name, func(t *testing.T) {
				t.Parallel()
				replicas := &awayReplicas{back: time.Now().Add(time.Hour), err: replicasAway{}, asked: make(chan struct{}, 1)}
				b, done := newReplicaHoldBackend(t, replicas), make(chan error, 1)
				b.walHold = frontend.WALHoldConfig{MaxHold: time.Hour, HostIOTimeout: 2 * time.Hour}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				go func() { done <- command.run(frontend.WithReplicaHold(ctx, time.Now()), b) }()
				<-replicas.asked
				before := b.storage.NextLSN()
				if err := c.end(b, cancel); err != nil {
					t.Error(err)
				}
				if err := <-done; !errors.Is(err, c.want) {
					t.Fatalf("the answer is %v, want %v", err, c.want)
				}
				if stored := b.storage.NextLSN() - before; stored != 0 {
					t.Fatalf("%d blocks are stored, want none", stored)
				}
			})
		}
	}
}
