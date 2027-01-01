package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// flushWithSlotFsync runs one flush in the background and calls hook in front
// of the fsync of the two descriptor slots that its checkpoint writes: with 1
// for the checkpoint itself, with 2 for the rollover behind it. The test ring
// is small: a flush makes a checkpoint for each dirty block, so there is one.
func flushWithSlotFsync(t *testing.T, s *WALStore, hook func(n int)) chan error {
	t.Helper()
	if n := s.dm.len(); n != 1 {
		t.Fatalf("setup: %d dirty blocks, want 1", n)
	}
	p := s.v3.pub
	s.v3.testMapPrepared = func() { // the flush writes slots before and after its checkpoint too
		p.descMu.Lock()
		defer p.descMu.Unlock()
		fsync, n := p.io.fsync, 0
		p.io.fsync = func() error {
			if n++; n <= 2 {
				hook(n)
			}
			return fsync()
		}
	}
	done := make(chan error, 1)
	go func() { done <- s.flusher.flushOnce() }()
	return done
}

// writerFloor is the position below which a writer takes the ring for free.
func writerFloor(s *WALStore) uint64 {
	_, floor, _ := s.v3.pub.walSnapshotV3()
	return floor
}

// Reads and writes go on while a checkpoint writes its descriptor slots.
func TestReadsAndWritesGoOnWhileACheckpointIsFsynced(t *testing.T) {
	ctx, cancel := waits.Deadline(t, context.Background(), 30*time.Second)
	defer cancel()
	s, _ := newMappedCheckpointStoreV3(t)
	writeSynced(t, s, 1, 1)
	gates := []*waits.Gate{waits.NewGate(t), waits.NewGate(t)}
	flushed := flushWithSlotFsync(t, s, func(n int) { gates[n-1].Arrive() })
	for i, gate := range gates {
		if err := gate.Arrived(ctx, "the fsync of a slot"); err != nil {
			t.Fatal(err)
		}
		lba, done := uint32(10+i), make(chan error, 1)
		go func() {
			_, err := s.Write(lba, blk(9))
			if err == nil {
				_, err = s.Read(lba)
			}
			done <- err
		}()
		during, stop := waits.Deadline(t, ctx, 5*time.Second)
		err, waitErr := waits.Recv(during, "a write and a read during the fsync", done)
		stop()
		gate.Release()
		if waitErr != nil || err != nil {
			t.Fatalf("slot %d: %v %v", i+1, waitErr, err)
		}
	}
	if err, waitErr := waits.Recv(ctx, "the flush", flushed); waitErr != nil || err != nil {
		t.Fatal(waitErr, err)
	}
	if cp, dirty := s.CheckpointLSN(), s.dm.len(); cp != 1 || dirty != 2 {
		t.Fatalf("checkpoint %d with %d dirty blocks, want 1 and the two blocks written meanwhile", cp, dirty)
	}
}

// A checkpoint's publications release WAL bytes. To a writer they are not free
// before the dirty references to them are gone. That takes the store lock:
// here a reader has it when the publications have ended.
func TestReleasedWALBytesAreNotFreeBeforeTheirReferencesAreGone(t *testing.T) {
	ctx, cancel := waits.Deadline(t, context.Background(), 30*time.Second)
	defer cancel()
	s, _ := newMappedCheckpointStoreV3(t)
	writeSynced(t, s, 1, 1)
	atFsync := make(chan uint64, 2)
	var reading atomic.Bool
	flushed := flushWithSlotFsync(t, s, func(n int) {
		atFsync <- writerFloor(s)
		if n == 2 {
			reading.Store(s.mu.TryRLock())
		}
	})
	if err := waits.Poll(ctx, "both publications", time.Millisecond, func(context.Context) (bool, error) {
		floor, ok := s.v3.pub.reuseFloor() // what the slots say
		return ok && floor > 0, nil
	}); err != nil {
		t.Fatal(err)
	}
	if !reading.Load() {
		t.Fatal("the store lock is held during the fsync of a slot")
	}
	if err := waits.Absent(ctx, "a new floor for writers while a reader has the store lock", 100*time.Millisecond, func() bool { return writerFloor(s) > 0 }); err != nil {
		t.Error(err)
	}
	if dirty := s.dm.len(); dirty != 1 {
		t.Errorf("%d dirty blocks while a reader has the store lock, want 1", dirty)
	}
	s.mu.RUnlock()
	if err, waitErr := waits.Recv(ctx, "the flush", flushed); waitErr != nil || err != nil {
		t.Fatal(waitErr, err)
	}
	if first, second := <-atFsync, <-atFsync; first != 0 || second != 0 {
		t.Errorf("the floor for writers was %d and %d at the two fsyncs, want 0", first, second)
	}
	if dirty, floor := s.dm.len(), writerFloor(s); dirty != 0 || floor == 0 {
		t.Fatalf("after the flush: %d dirty blocks, floor %d; want none, and a new floor", dirty, floor)
	}
	if !bytes.Equal(readV3(t, s, 1), blk(1)) {
		t.Fatal("block 1 lost its bytes")
	}
}

// A write settles a rollover that it finds open. If a checkpoint has published
// its first slot by then, the write publishes the second one. That frees
// nothing: the dirty references are the checkpoint's to retire.
func TestAWriteThatRollsACheckpointOverFreesNothing(t *testing.T) {
	s, _ := newMappedCheckpointStoreV3(t)
	for range 2 { // two records of one block: one checkpoint releases both
		writeSynced(t, s, 1, 1)
	}
	p := s.v3.pub
	first := s.v3.w.reclaimThroughV3(1)
	slots, wrote, floor := 0, false, uint64(0)
	s.v3.testMapPrepared = func() {
		if _, err := p.publish(nil, nil, func(d *descriptorV3) error { // an open rollover: only one slot has the new tail
			d.RetainedTail, d.RetainedHead = first, max(d.RetainedHead, first)
			return nil
		}); err != nil {
			t.Error(err)
		}
		p.trace = func(event string) {
			if event == "hold fileSyncMu" {
				slots++
			}
			if event != "lock descMu" || slots != 1 || wrote {
				return
			}
			wrote = true // between the checkpoint's two publications
			if !s.mu.TryRLock() {
				t.Error("the store lock is held between the two publications")
				return
			}
			s.mu.RUnlock()
			if _, err := s.Write(9, blk(9)); err != nil {
				t.Error(err)
			}
			if both, ok := p.reuseFloor(); slots != 2 || !ok || both <= first {
				t.Errorf("setup: the write has published %d slots, floor %d", slots-1, both)
			}
			floor = writerFloor(s)
		}
	}
	err := s.flusher.flushOnce()
	p.trace = nil
	if err != nil || !wrote {
		t.Fatalf("flush: %v, wrote meanwhile: %v", err, wrote)
	}
	if floor != 0 {
		t.Errorf("the floor for writers was %d with the references in use, want 0", floor)
	}
	if dirty, floor := s.dm.len(), writerFloor(s); dirty != 1 || floor <= first {
		t.Fatalf("after the flush: %d dirty blocks, floor %d; want only the new block, and a floor above %d", dirty, floor, first)
	}
	for _, lba := range []uint32{1, 9} {
		if !bytes.Equal(readV3(t, s, lba), blk(byte(lba))) {
			t.Fatalf("block %d lost its bytes", lba)
		}
	}
}

// What starts from the store's checkpoint while a newer one is being published
// waits for that one, and is not refused behind it.
func TestACheckpointThatIsBeingPublishedIsLetThrough(t *testing.T) {
	for _, tc := range []struct {
		what  string
		start func(t *testing.T, ctx context.Context, s *WALStore) (op func() error, check func() error)
	}{
		{"a local mark", func(t *testing.T, ctx context.Context, s *WALStore) (func() error, func() error) {
			s.HoldExtentDrainUntilChunkLayer()
			if _, err := s.Recover(); err != nil {
				t.Fatal(err)
			}
			if err := s.InitializeChunkCoverage(ctx, 7, func(uint64, uint64) (ChunkCoverageSeed, error) {
				return ChunkCoverageSeed{}, nil
			}, coverageNoPages); err != nil {
				t.Fatal(err)
			}
			s.drainHeld.Store(false)
			return func() error { return s.MarkChunksLocal([]uint64{5}) }, func() error {
				if got, _, err := s.Coverage(5); err != nil || got != CoverageAll {
					return fmt.Errorf("the marked chunk: coverage %v, %v", got, err)
				}
				return nil
			}
		}},
		{"the map of a cut", func(t *testing.T, _ context.Context, s *WALStore) (func() error, func() error) {
			l := attachCleanMapFixtureV3(t, s, newFakeChunkRemote(), chunkHead{}).(*chunkLayerImpl)
			return func() error {
					l.persistCapturedMapV3(map[uint64]uint64{5: l.chunkVersion(5)})
					return nil
				}, func() error {
					es, _, err := readChunkLSNMapV3(s.v3.ownedMap.fd, s.v3.pub.current(), 4)
					if err == nil && es[5].Unknown {
						err = errors.New("the map on disk does not have the chunk that the cut settled")
					}
					return err
				}
		}},
		{"a seed", func(t *testing.T, _ context.Context, s *WALStore) (func() error, func() error) {
			return func() error { return s.SeedChunkFrontier(10) }, func() error {
				if cp := s.v3.pub.current().CheckpointLSN; cp != 10 {
					return fmt.Errorf("checkpoint at %d, want 10", cp)
				}
				return nil
			}
		}},
	} {
		t.Run(tc.what, func(t *testing.T) {
			ctx, cancel := waits.Deadline(t, context.Background(), 30*time.Second)
			defer cancel()
			s, _ := newMappedCheckpointStoreV3(t)
			op, check := tc.start(t, ctx, s)
			writeSynced(t, s, 1, 1)
			gate := waits.NewGate(t)
			flushed := flushWithSlotFsync(t, s, func(n int) {
				if n == 1 {
					gate.Arrive()
				}
			})
			if err := gate.Arrived(ctx, "the fsync of the checkpoint's slot"); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- op() }()
			if err := waits.Absent(ctx, tc.what+" that ends before the checkpoint", 100*time.Millisecond, func() bool { return len(done) > 0 }); err != nil {
				t.Error(err)
			}
			gate.Release()
			for what, end := range map[string]chan error{"the flush": flushed, tc.what: done} {
				if err, waitErr := waits.Recv(ctx, what, end); waitErr != nil || err != nil {
					t.Errorf("%s: %v %v", what, waitErr, err)
				}
			}
			if err := check(); err != nil {
				t.Error(err)
			}
		})
	}
}
