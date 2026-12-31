package volume

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/engine"
	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/replication"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// storeOfReplication is a replication slot that speaks for a real store.
type storeOfReplication struct {
	*stubReplication
	volume *replication.ReplicationVolume
}

func (r storeOfReplication) LocalStoreStopped() error { return r.volume.LocalStoreStopped() }

// hostOverAStore is a host whose replica rB is healthy at epoch 2, over a real store.
func hostOverAStore(t *testing.T) (*Host, *storage.WALStore, *durable.StorageBackend) {
	t.Helper()
	store, err := storage.CreateWALStore(filepath.Join(t.TempDir(), "store"), 64, 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if _, err := store.Recover(); err != nil {
		t.Fatal(err)
	}
	h, _, rep := newStubbedHost(t, "vol1", "rB", &orderingRecorder{})
	h.cfg.AckProfile = "sync_quorum"
	h.view = NewAdapterProjectionView(&mutableProjector{p: engine.ReplicaProjection{Mode: engine.ModeHealthy, Epoch: 2, EndpointVersion: 1}}, "vol1", "rB", h)
	h.replicationMu.Lock()
	h.setReplicationLocked(storeOfReplication{rep, replication.NewReplicationVolume("vol1", store)})
	h.replicationMu.Unlock()
	if err := h.SetSelfFence(&switchFencer{}); err != nil {
		t.Fatal(err)
	}
	b := durable.NewStorageBackend(store, h.view, frontend.Identity{VolumeID: "vol1", ReplicaID: "rB", Epoch: 2, EndpointVersion: 1})
	b.SetOperational(true, "test")
	return h, store, b
}

var errDisk = errors.New("injected disk error")

// A failed write or sync of the local disk stops the store for good. The
// primary of a replicated volume then serves nothing, reports io_error and
// answers blockmaster's probe that it is not ready, which makes another replica
// the primary. The command that met the error gets the answer of the later ones:
// this replica is not the one to ask. Where no other replica takes over, a
// volume's only copy or best-effort, the guest gets the error, and reads work.
func TestAPrimaryWhoseDiskFailedStepsDown(t *testing.T) {
	ctx, block := context.Background(), make([]byte, 4096)
	peer := []*control.ReplicaDescriptor{{ReplicaId: "rC", Epoch: 2, EndpointVersion: 1, DataAddr: "127.0.0.1:3", CtrlAddr: "127.0.0.1:4"}}
	write := func(b *durable.StorageBackend) error { _, err := b.Write(ctx, 0, block); return err }
	sync := func(b *durable.StorageBackend) error { return b.Sync(ctx) }
	failWrites := func(s *storage.WALStore) { s.FailWALWritesForTest(errDisk) }
	failSyncs := func(s *storage.WALStore) { s.WrapSyncForTest(func(func() error) error { return errDisk }) }
	for _, c := range []struct {
		name  string
		peers []*control.ReplicaDescriptor
		ack   string
		fail  func(*storage.WALStore)
		meet  func(*durable.StorageBackend) error
		steps bool
	}{
		{"a write", peer, "sync_quorum", failWrites, write, true},
		{"a sync", peer, "sync_quorum", failSyncs, sync, true},
		{"a write of the only copy", nil, "sync_quorum", failWrites, write, false},
		{"a sync of the only copy", nil, "sync_quorum", failSyncs, sync, false},
		{"a write of a best-effort volume", peer, "best_effort", failWrites, write, false},
		{"a sync of a best-effort volume, as the flag spells it", peer, "best-effort", failSyncs, sync, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			h, store, b := hostOverAStore(t)
			status := NewStatusServer(h.view)
			status.SetDurableStatusSource(backendStatusSource{volumeID: "vol1", b: b})
			h.SetProbeRoleSource(status.ProbeRoles)
			fact := selfFact(2)
			h.cfg.AckProfile, fact.Peers, fact.AckProfile = c.ack, c.peers, c.ack
			h.applyFixtureFact(fact)
			if err := write(b); err != nil {
				t.Fatalf("the write before the error: %v", err)
			}
			if s := reportSlot(t, h); !h.probeAnswer(1).GetPrimaryReady() || !s.Eligible {
				t.Fatalf("before the error: probe %v, slot %v; want a primary that serves", h.probeAnswer(1), s)
			}

			c.fail(store)
			err := c.meet(b)
			ready, slot, why := h.probeAnswer(2).GetPrimaryReady(), reportSlot(t, h), status.statusProjection().NotReadyReason
			_, readErr := b.Read(ctx, 0, make([]byte, 4096))
			if !c.steps {
				if !errors.Is(err, errDisk) || frontend.ClassifyBackendError(ctx, err) != frontend.BackendErrorPermanent {
					t.Errorf("the command that met the error: %v; want the disk error for the guest", err)
				}
				if !ready || !slot.Eligible || why != "" || readErr != nil {
					t.Errorf("ready %t, slot %v, status %q, read %v; want it to go on", ready, slot, why, readErr)
				}
				return
			}
			if frontend.ClassifyBackendError(ctx, err) != frontend.BackendErrorStale || !errors.Is(err, frontend.ErrEffectUncertain) || !strings.Contains(err.Error(), errDisk.Error()) {
				t.Errorf("the command that met the error: %v; want the next primary asked, and the cause named", err)
			}
			if !errors.Is(readErr, frontend.ErrStalePrimary) {
				t.Errorf("a read after the error: %v; want %v", readErr, frontend.ErrStalePrimary)
			}
			if ready || slot.Eligible || slot.UnhealthyReason != UnhealthyIOError {
				t.Errorf("blockmaster is told: ready %t, eligible %t, reason %q; want not ready, not eligible, %s", ready, slot.Eligible, slot.UnhealthyReason, UnhealthyIOError)
			}
			if !strings.Contains(why, errDisk.Error()) {
				t.Errorf("status: %q; want the disk error", why)
			}
		})
	}
}

// A supporting replica whose disk failed is not a replica to promote.
func TestAReplicaWhoseDiskFailedIsNotReadyForPromotion(t *testing.T) {
	h, store, _ := hostOverAStore(t)
	h.SetProbeRoleSource(func() (bool, bool) { return true, false }) // its own view: ready
	if err := h.fenceSelf(selfRoleReplica, 2); err != nil {
		t.Fatal(err)
	}
	if s := reportSlot(t, h); !h.probeAnswer(1).GetReplicaReady() || !s.Eligible {
		t.Fatalf("before the error: probe %v, slot %v; want a replica that is ready", h.probeAnswer(1), s)
	}
	store.FailWALWritesForTest(errDisk)
	if _, err := store.Write(0, make([]byte, 4096)); !errors.Is(err, errDisk) {
		t.Fatalf("a write of the store: %v; want %v", err, errDisk)
	}
	if s := reportSlot(t, h); h.probeAnswer(2).GetReplicaReady() || s.Eligible || s.UnhealthyReason != UnhealthyIOError {
		t.Errorf("after the error: ready %t, eligible %t, reason %q; want not ready, not eligible, %s", h.probeAnswer(2).GetReplicaReady(), s.Eligible, s.UnhealthyReason, UnhealthyIOError)
	}
}
