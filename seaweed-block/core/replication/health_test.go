package replication

import (
	"context"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/recovery"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/transport"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// flushOne writes one block to the primary, ships it and flushes.
func flushOne(t *testing.T, v *ReplicationVolume, lba uint32) error {
	t.Helper()
	data := make([]byte, 4096)
	lsn, err := v.store.Write(lba, data)
	if err != nil {
		t.Fatal(err)
	}
	_ = v.OnLocalWrite(t.Context(), LocalWrite{LBA: lba, LSN: lsn, Data: data})
	return v.Sync(t.Context(), lsn)
}

func TestHealthCountsTheReplicasOfAVolume(t *testing.T) {
	for _, c := range []struct {
		mode     DurabilityMode
		peers    int
		required int
	}{
		{DurabilityBestEffort, 0, 1}, {DurabilityBestEffort, 2, 1},
		{DurabilitySyncQuorum, 0, 1}, {DurabilitySyncQuorum, 1, 2}, {DurabilitySyncQuorum, 2, 2}, {DurabilitySyncQuorum, 3, 3},
		{DurabilitySyncAll, 2, 3},
	} {
		v := volumeHarness(t, "vol1")
		v.SetDurabilityMode(c.mode)
		var targets []ReplicaTarget
		for _, id := range []string{"r4", "r3", "r2"}[:c.peers] {
			addr, _ := replicaHarness(t, id)
			targets = append(targets, targetFor(id, addr, 1, 1))
		}
		if err := v.UpdateReplicaSet(1, targets); err != nil {
			t.Fatal(err)
		}
		h, ok := v.Health()
		if !ok || h.Replicas != c.peers+1 || h.InSync != c.peers+1 || h.Required != c.required || len(h.Peers) != c.peers {
			t.Errorf("%s, %d peers: %+v, %v; want %d required", c.mode, c.peers, h, ok, c.required)
		}
	}
}

func TestHealthSaysHowFarBehindAReplicaIs(t *testing.T) {
	addr2, _ := replicaHarness(t, "r2")
	addr3, _ := replicaHarness(t, "r3")
	v := volumeHarness(t, "vol1")
	v.SetDurabilityMode(DurabilitySyncAll) // a flush returns when both have answered
	if err := v.UpdateReplicaSet(1, []ReplicaTarget{targetFor("r3", addr3, 1, 1), targetFor("r2", addr2, 1, 1)}); err != nil {
		t.Fatal(err)
	}
	peers := func(want ...PeerHealth) {
		t.Helper()
		if h, ok := v.Health(); !ok || !reflect.DeepEqual(h.Peers, want) {
			t.Fatalf("%+v, %v; want %+v", h.Peers, ok, want)
		}
	}
	healthy := func(id string) PeerHealth { return PeerHealth{ReplicaID: id, State: ReplicaHealthy, InSync: true} }
	peers(healthy("r2"), healthy("r3")) // a new volume: neither was asked for its end
	if err := flushOne(t, v, 0); err != nil {
		t.Fatal(err)
	}
	r2 := PeerHealth{ReplicaID: "r2", State: ReplicaHealthy, InSync: true, Answered: true}
	r3 := PeerHealth{ReplicaID: "r3", State: ReplicaHealthy, InSync: true, Answered: true}
	peers(r2, r3)

	v.SetDurabilityMode(DurabilitySyncQuorum)
	v.peers["r3"].Invalidate("test")
	for lba := uint32(1); lba < 4; lba++ {
		if err := flushOne(t, v, lba); err != nil {
			t.Fatal(err)
		}
	}
	r3 = PeerHealth{ReplicaID: "r3", State: ReplicaDegraded, Answered: true, Behind: 3}
	peers(r2, r3)
	if h, _ := v.Health(); h.InSync != 2 || h.Required != 2 {
		t.Errorf("one of three is degraded: %+v", h)
	}
	v.peers["r3"].NoteEnd(2) // what a probe found
	r3.Behind = 2
	peers(r2, r3)

	// A flush that is not acknowledged promises nothing.
	v.peers["r2"].Invalidate("test")
	if err := flushOne(t, v, 4); err == nil {
		t.Fatal("a flush without a quorum succeeded")
	}
	r2 = PeerHealth{ReplicaID: "r2", State: ReplicaDegraded, Answered: true}
	peers(r2, r3)

	// Replicas that are attached anew are measured against what the primary has.
	if err := v.UpdateReplicaSet(2, []ReplicaTarget{targetFor("r2", addr2, 2, 1), targetFor("r3", addr3, 2, 1)}); err != nil {
		t.Fatal(err)
	}
	r2.Behind, r3.Behind = 1, 4
	peers(r2, r3)
}

// A change of the replicas waits for one that does not answer. A scrape is told
// at once that nothing can be said now.
func TestHealthDoesNotWaitForAChangeOfTheReplicas(t *testing.T) {
	v := volumeHarness(t, "vol1")
	if _, err := v.store.Write(0, make([]byte, 4096)); err != nil { // something for the new replica to confirm
		t.Fatal(err)
	}
	silent := waits.Listen(t)
	changed := make(chan error, 1)
	go func() {
		changed <- v.UpdateReplicaSet(1, []ReplicaTarget{targetFor("r2", silent.Addr().String(), 1, 1)})
	}()
	conn, err := silent.Accept() // the change now waits for this replica
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := waits.Deadline(t, context.Background(), 2*time.Second)
	defer cancel()
	said := make(chan bool, 1)
	go func() { _, ok := v.Health(); said <- ok }()
	if ok, err := waits.Recv(ctx, "the health during the change", said); err != nil || ok {
		t.Errorf("during the change: %v, %v; want a refusal", ok, err)
	}
	_ = conn.Close()
	if err := <-changed; err != nil {
		t.Fatal(err)
	}
	if h, ok := v.Health(); !ok || len(h.Peers) != 1 || h.Peers[0] != (PeerHealth{ReplicaID: "r2", State: ReplicaDegraded}) {
		t.Errorf("after it: %+v, %v", h, ok)
	}
}

// watchedStore calls onRead before it reads a block, and onSync before a sync.
type watchedStore struct {
	storage.LogicalStorage
	onRead func(lba uint32)
	onSync func()
}

func (s *watchedStore) Read(lba uint32) ([]byte, error) {
	if s.onRead != nil {
		s.onRead(lba)
	}
	return s.LogicalStorage.Read(lba)
}

func (s *watchedStore) Sync() (uint64, error) {
	if s.onSync != nil {
		s.onSync()
	}
	return s.LogicalStorage.Sync()
}

func TestHealthSaysHowFarARebuildIs(t *testing.T) {
	const blocks, size = 10000, 512 // it is noted after every 4096 blocks
	ctx, cancel := waits.Deadline(t, context.Background(), 20*time.Second)
	defer cancel()
	addr, _ := replicaHarness(t, "r2")
	rebuilds := waits.Listen(t)
	primary := &watchedStore{LogicalStorage: storage.NewBlockStore(blocks, size)}
	replica := &watchedStore{LogicalStorage: storage.NewBlockStore(blocks, size)}
	v := NewReplicationVolume("vol1", primary)
	t.Cleanup(func() { _ = v.Close() })
	coord := recovery.NewPeerShipCoordinator()
	v.SetDualLaneExecutorFactory(func(s storage.LogicalStorage, addr, id string) *transport.BlockExecutor {
		return transport.NewBlockExecutorWithDualLane(s, addr, rebuilds.Addr().String(), coord, recovery.ReplicaID(id))
	})
	if err := v.UpdateReplicaSet(1, []ReplicaTarget{targetFor("r2", addr, 1, 1)}); err != nil {
		t.Fatal(err)
	}
	if _, err := primary.Write(0, make([]byte, size)); err != nil {
		t.Fatal(err)
	}
	progress := func() (sent, all uint64) {
		for ctx.Err() == nil {
			if h, ok := v.Health(); ok {
				return h.Peers[0].RebuildSent, h.Peers[0].RebuildSize
			}
		}
		return 0, 0
	}
	primary.onRead = func(lba uint32) { // the blocks before this one are sent
		if lba%1000 != 0 {
			return
		}
		if sent, all := progress(); sent != uint64(lba)/4096*4096*size || all != blocks*size {
			t.Errorf("at block %d: %d of %d bytes are sent", lba, sent, all)
		}
	}
	var atBarrier atomic.Uint64
	replica.onSync = func() { // the last one is for the barrier: every block is sent
		if sent, _ := progress(); sent > 0 {
			atBarrier.Store(sent)
		}
	}
	go recovery.NewReplicaBridge(replica).AcceptDualLaneLoop(ctx, rebuilds)

	req := RuntimeRecoveryRequest{ReplicaID: "r2", TargetDataAddr: addr, SessionID: v.PeerStatuses()[0].SessionID + 1, Epoch: 1, EndpointVersion: 1, BasePinLSN: 1, FrontierHintLSN: 1}
	if err := v.StartRuntimeRecovery(ctx, req); err != nil {
		t.Fatal(err)
	}
	if err := waits.Poll(ctx, "the replica is rebuilt", 10*time.Millisecond, func(ctx context.Context) (bool, error) {
		st, err := v.RuntimeRecoveryStatus(ctx, req)
		return st.State == transport.RecoverySessionStateCaughtUp, err
	}); err != nil {
		t.Fatal(err)
	}
	if got := atBarrier.Load(); got != blocks*size {
		t.Errorf("when every block was sent: %d bytes, want %d", got, blocks*size)
	}
	if sent, all := progress(); sent != 0 || all != 0 {
		t.Errorf("after the rebuild: %d of %d bytes are sent, want none", sent, all)
	}
}
