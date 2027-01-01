package transport

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math/rand"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/recovery"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

const (
	heldBlocks = 512 // of a volume in these tests
	heldChunk  = 8   // blocks of a chunk
)

// heldNode is one replica of a volume with its store on disk, its epoch table
// and its two ports. log is what its store must hold: entry i has LSN i+1.
type heldNode struct {
	t      *testing.T
	path   string
	store  *storage.WALStore
	epochs *EpochTable
	log    []heldEntry
	reads  atomic.Uint64 // blocks read as a primary: those that a rebuild sends
	gate   *ReplicaListener
	dual   string // address of the rebuild port
	stop   func() // closes both ports
	old    bool   // its probe answer does not say that it answers which chunks it holds
}

type heldEntry struct {
	epoch uint64
	lba   uint32
	value uint64
}

// heldReads counts what the base lane reads of its primary's store.
type heldReads struct {
	*storage.WALStore
	n *atomic.Uint64
}

func (r heldReads) Read(lba uint32) ([]byte, error) { r.n.Add(1); return r.WALStore.Read(lba) }

func newHeldNode(t *testing.T) *heldNode {
	t.Helper()
	n := &heldNode{t: t, path: filepath.Join(t.TempDir(), "v")}
	s, err := storage.CreateWALStoreWithOptions(n.path, heldBlocks, 4096, storage.WALStoreOptions{ChunkBlocks: heldChunk})
	if err != nil {
		t.Fatal(err)
	}
	n.serve(s)
	t.Cleanup(func() { n.stop(); _ = n.store.Close() })
	return n
}

func (n *heldNode) serve(s *storage.WALStore) {
	n.t.Helper()
	s.DisableAutoFlushForRecoveryTest() // a checkpoint is made by restart only
	epochs, err := LoadEpochTable(n.path+".epochs", "v1")
	if err != nil {
		n.t.Fatal(err)
	}
	gate := g1Listener(n.t, s, "")
	gate.SetEpochTable(epochs)
	dual := waits.Listen(n.t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		recovery.NewReplicaBridgeWithGate(s, gate).AcceptDualLaneLoop(ctx, dual)
	}()
	n.store, n.epochs, n.gate = s, epochs, gate
	n.dual, n.stop = dual.Addr().String(), func() { cancel(); _ = dual.Close(); <-done; gate.Stop() }
}

// restart stops the node and starts it on the same files; its store is at a
// checkpoint of its whole log then.
func (n *heldNode) restart() {
	n.t.Helper()
	n.stop()
	if err := n.store.Close(); err != nil {
		n.t.Fatal(err)
	}
	s, err := storage.OpenWALStore(n.path)
	if err != nil {
		n.t.Fatal(err)
	}
	if _, err := s.Recover(); err != nil {
		n.t.Fatal(err)
	}
	n.serve(s)
}

func heldBlock(value uint64) []byte {
	return bytes.Repeat(binary.BigEndian.AppendUint64(nil, value), 4096/8)
}

func (n *heldNode) apply(e heldEntry) {
	n.t.Helper()
	lsn := uint64(len(n.log) + 1)
	if err := n.epochs.Note(e.epoch, lsn); err != nil {
		n.t.Fatal(err)
	}
	if err := n.store.ApplyEntry(e.lba, heldBlock(e.value), lsn); err != nil {
		n.t.Fatalf("apply %+v at LSN %d: %v", e, lsn, err)
	}
	n.log = append(n.log, e)
}

// rebuildFrom has the primary probe and rebuild the node, and returns the
// number of blocks that it sent.
func (n *heldNode) rebuildFrom(primary *heldNode, session, epoch uint64) uint64 {
	n.t.Helper()
	if err := n.gate.AdmitAsReplica(epoch); err != nil {
		n.t.Fatal(err)
	}
	exec := NewBlockExecutorWithDualLane(heldReads{primary.store, &primary.reads}, n.gate.Addr(), n.dual, recovery.NewPeerShipCoordinator(), "r2")
	defer exec.Stop()
	exec.SetEpochTable(primary.epochs)
	closed := make(chan adapter.SessionCloseResult, 1)
	exec.SetOnSessionClose(func(r adapter.SessionCloseResult) { closed <- r })
	if p := exec.Probe("r2", "", "", session, epoch, 1); !p.Success {
		n.t.Fatalf("probe: %+v", p)
	}
	if n.old {
		exec.replicaSaysHeld.Store(false)
	}
	before := primary.reads.Load()
	if err := exec.StartRebuild("r2", session+1, epoch, 1, uint64(len(primary.log))); err != nil {
		n.t.Fatal(err)
	}
	ctx, cancel := waits.Deadline(n.t, n.t.Context(), 20*time.Second)
	defer cancel()
	r, err := waits.Recv(ctx, "the end of the rebuild", closed)
	if err != nil {
		n.t.Fatal(err)
	}
	if !r.Success || r.AchievedLSN != uint64(len(primary.log)) {
		n.t.Fatalf("rebuild: %+v; want success at LSN %d", r, len(primary.log))
	}
	n.log = append([]heldEntry(nil), primary.log...)
	return primary.reads.Load() - before
}

// check compares every block with what the node's log says.
func (n *heldNode) check(what string) {
	n.t.Helper()
	want := make([]uint64, heldBlocks)
	for _, e := range n.log {
		want[e.lba] = e.value
	}
	for lba, value := range want {
		got, err := n.store.Read(uint32(lba))
		if err != nil {
			n.t.Fatal(err)
		}
		if !bytes.Equal(got, heldBlock(value)) {
			n.t.Fatalf("%s: block %d is %x; want %x", what, lba, got[:8], heldBlock(value)[:8])
		}
	}
}

// Any history of two replicas ends with equal blocks after a rebuild:
// failovers that leave a tail that only one of them has, writes that one
// missed, restarts at any point. The rebuild sends what the other lacks, not
// the volume.
func TestARebuildOfAnyHistoryLeavesEqualBlocks(t *testing.T) {
	for seed := int64(1); seed <= 12; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			rnd := rand.New(rand.NewSource(seed))
			nodes := []*heldNode{newHeldNode(t), newHeldNode(t)}
			p, epoch, value, session := 0, uint64(1), uint64(0), uint64(10)
			shared := true // the other one's log is a prefix of the primary's
			var sent, rebuilds uint64
			write := func() {
				value++
				nodes[p].apply(heldEntry{epoch, uint32(rnd.Intn(heldBlocks)), value})
			}
			rebuild := func() {
				primary, other := nodes[p], nodes[1-p]
				for len(primary.log) < len(other.log)+1 {
					write() // a base below the other's end is refused
				}
				session += 2
				sent += other.rebuildFrom(primary, session, epoch)
				rebuilds++
				shared = true
				other.check(fmt.Sprintf("rebuild %d", rebuilds))
				if got, want := fmt.Sprint(other.epochs.Rows()), fmt.Sprint(primary.epochs.Rows()); got != want {
					t.Fatalf("rebuild %d: epochs %s; want the primary's %s", rebuilds, got, want)
				}
			}
			for step := 0; step < 60; step++ {
				primary, other := nodes[p], nodes[1-p]
				switch x := rnd.Intn(20); {
				case x < 12: // a few writes; the other one gets them all, or none of them
					follow := shared && len(other.log) == len(primary.log) && rnd.Intn(3) > 0
					for i := rnd.Intn(6); i >= 0; i-- {
						if write(); follow {
							other.apply(primary.log[len(primary.log)-1])
						}
					}
				case x < 14:
					nodes[rnd.Intn(2)].restart()
				case x < 17: // the other one takes over; the primary may have a tail of its own
					shared = shared && len(other.log) == len(primary.log)
					p, epoch = 1-p, epoch+1
				default:
					rebuild()
				}
			}
			rebuild()
			nodes[1-p].restart()
			nodes[1-p].check("after a restart")
			t.Logf("%d rebuilds sent %d of %d blocks", rebuilds, sent, rebuilds*heldBlocks)
			if sent*2 > rebuilds*heldBlocks {
				t.Errorf("%d rebuilds sent %d blocks of a volume of %d: most of what they sent was there already", rebuilds, sent, heldBlocks)
			}
		})
	}
}

// What a rebuild sends in each case, in blocks: whole chunks of 8.
func TestARebuildSendsWhatTheReplicaLacks(t *testing.T) {
	var value uint64
	write := func(epoch uint64, lbas []uint32, nodes ...*heldNode) {
		for _, lba := range lbas {
			value++
			for _, n := range nodes {
				n.apply(heldEntry{epoch, lba, value})
			}
		}
	}
	for _, tc := range []struct {
		name    string
		history func(p, r *heldNode)
		sent    uint64
	}{
		{"a new replica: the chunks that were written", func(p, r *heldNode) {
			write(2, []uint32{3, 70, 71}, p)
		}, 16},
		{"a replica that was away: the chunk written since", func(p, r *heldNode) {
			write(2, []uint32{0, 8, 16, 24, 32}, p, r)
			r.restart()
			write(2, []uint32{17}, p)
		}, 8},
		{"a replica that lacks nothing but had not checkpointed: what it wrote since", func(p, r *heldNode) {
			write(2, []uint32{0, 8, 16}, p, r)
			r.restart()
			write(2, []uint32{25, 33}, p, r)
		}, 16},
		{"a former primary with a tail of its own: that chunk too", func(p, r *heldNode) {
			write(1, []uint32{0, 8, 16, 24}, p, r)
			write(1, []uint32{40}, r)
			r.restart()
			write(2, []uint32{9, 10}, p)
		}, 16},
		{"no history in common: all that either wrote", func(p, r *heldNode) {
			write(1, []uint32{0, 8}, r)
			r.restart()
			write(2, []uint32{8, 9, 16}, p)
		}, 24},
		{"after an install that did not complete: the volume", func(p, r *heldNode) {
			write(2, []uint32{0, 8}, p, r)
			r.restart()
			if _, err := storage.BeginInstall(r.store, 2, [16]byte{9}); err != nil {
				r.t.Fatal(err)
			}
		}, heldBlocks},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, r := newHeldNode(t), newHeldNode(t)
			tc.history(p, r)
			if sent := r.rebuildFrom(p, 10, 2); sent != tc.sent {
				t.Errorf("sent %d blocks; want %d", sent, tc.sent)
			}
			r.check("after the rebuild")
			if sent := r.rebuildFrom(p, 20, 2); sent != 0 {
				t.Errorf("a second rebuild sent %d blocks; want none", sent)
			}
		})
	}
}

// A replica from before the question does not say in its probe answer that it
// answers. It is not asked, and gets the whole volume.
func TestAReplicaFromBeforeTheQuestionGetsTheVolume(t *testing.T) {
	lineage := RecoveryLineage{SessionID: 1, Epoch: 1, EndpointVersion: 1, FrontierHint: 1, TargetLSN: 1}
	for size, says := range map[int]bool{probeRespSize: false, probeRespSize + 1: true} {
		b := EncodeProbeResp(ProbeResponse{Lineage: lineage, SaysHeld: says})
		if got, err := DecodeProbeResp(b); err != nil || len(b) != size || got.SaysHeld != says {
			t.Errorf("a probe answer of %d bytes: %+v, %v; want %d bytes, SaysHeld %t", len(b), got, err, size, says)
		}
	}
	p, r := newHeldNode(t), newHeldNode(t)
	p.apply(heldEntry{1, 3, 1})
	r.old = true
	if sent := r.rebuildFrom(p, 10, 1); sent != heldBlocks {
		t.Errorf("sent %d blocks; want %d", sent, heldBlocks)
	}
	r.check("after the rebuild")
}

// SharedWith is where two logs part. The logs grow as those of replicas do:
// each epoch has one writer, which goes on from its own log, and a replica
// takes a writer's log up to some entry or keeps what it has.
func TestSharedWithIsWhereTheLogsPart(t *testing.T) {
	rnd := rand.New(rand.NewSource(1))
	rowsOf := func(log []uint64) (rows []EpochRow) { // log[i] is the epoch of the entry at LSN i+1
		for i, epoch := range log {
			if i == 0 || epoch != log[i-1] {
				rows = append(rows, EpochRow{epoch, uint64(i + 1)})
			}
		}
		return rows
	}
	parted := 0
	for range 300 {
		logs := make([][]uint64, 3)
		for epoch := uint64(1); epoch <= 6; epoch++ {
			w := rnd.Intn(3)
			for range rnd.Intn(4) {
				logs[w] = append(logs[w], epoch)
			}
			for i := range logs {
				if i != w && rnd.Intn(2) == 0 {
					logs[i] = append([]uint64(nil), logs[w][:len(logs[w])-min(len(logs[w]), rnd.Intn(3))]...)
				}
			}
		}
		for i, mine := range logs {
			for j, theirs := range logs {
				var want int
				for want < min(len(mine), len(theirs)) && mine[want] == theirs[want] {
					want++
				}
				table, _ := LoadEpochTable("", "v1")
				if err := table.Replace(append(rowsOf(mine), EpochRow{99, uint64(len(mine) + 1)})); err != nil { // a row whose entry was never written
					t.Fatal(err)
				}
				if got := table.SharedWith(rowsOf(theirs), uint64(len(mine))); min(got, uint64(len(theirs))) != uint64(want) {
					t.Fatalf("%v and %v share %d entries; want %d", mine, theirs, got, want)
				}
				if i < j && want > 0 && want < min(len(mine), len(theirs)) {
					parted++
				}
				if _, err := table.Invalidate(); err != nil {
					t.Fatal(err)
				}
				if got := table.SharedWith(rowsOf(theirs), uint64(len(mine))); got != 0 {
					t.Fatalf("a table that a recovery left invalid answers %d", got)
				}
			}
		}
	}
	if parted < 20 {
		t.Fatalf("only %d pairs of logs part after a common beginning", parted)
	}
}
