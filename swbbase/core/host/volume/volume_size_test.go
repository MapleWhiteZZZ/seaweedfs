package volume

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// sizedStub is a store of blocks of 4096 bytes, on a disk with room for some.
type sizedStub struct {
	mu                  sync.Mutex
	blocks, shown, room uint32
	asked               int
	prezero             chan struct{} // set: a grow waits for it, or to be hurried
	begun               chan struct{} // gets a value when a grow waits
}

func (s *sizedStub) BlockSize() int { return 4096 }

func (s *sizedStub) NumBlocks() uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.blocks
}

func (s *sizedStub) VolumeBlocks() uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.shown != 0 {
		return min(s.shown, s.blocks)
	}
	return s.blocks
}

func (s *sizedStub) ShowBlocks(n uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.shown = n
}

// HurryGrow ends the wait of a grow; the stub needs it only once.
func (s *sizedStub) HurryGrow(hurry bool) {
	if hurry && s.prezero != nil {
		close(s.prezero)
	}
}

func (s *sizedStub) grow(bytes uint64) error {
	if s.prezero != nil {
		select {
		case s.begun <- struct{}{}:
		default:
		}
		<-s.prezero
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.asked++
	if bytes > uint64(s.room)*4096 {
		return errors.New("the disk is full")
	}
	s.blocks = uint32(bytes / 4096)
	return nil
}

func (s *sizedStub) tries() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.asked
}

func (s *sizedStub) makeRoom(blocks uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.room = blocks
}

// growingHost is a host of r1 whose stores grow; its other loops do not run.
func growingHost(t *testing.T) (*Host, *shipRebaser) {
	h, ship := shipHost(t, 0)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	h.wg.Add(1)
	go h.runGrow(ctx)
	return h, ship
}

// replicaLine is an assignment that has r2 as the primary and r1 as a replica.
func replicaLine(epoch uint64) *control.AssignmentFact {
	return &control.AssignmentFact{VolumeId: "v1", ReplicaId: "r2", Epoch: epoch, EndpointVersion: 1, DataAddr: "127.0.0.1:19503", CtrlAddr: "127.0.0.1:19504",
		Peers: []*control.ReplicaDescriptor{{ReplicaId: "r1", DataAddr: "127.0.0.1:19403", CtrlAddr: "127.0.0.1:19404", Epoch: epoch, EndpointVersion: 1}}}
}

func withSizes(f *control.AssignmentFact, shown, stores uint64) *control.AssignmentFact {
	f.SizeBytes, f.GrowToBytes = shown*4096, stores*4096
	return f
}

type reportedSize struct {
	store, served uint64 // in blocks
	refused       string
}

func reported(h *Host) reportedSize {
	s := h.buildReport().GetSlots()[0]
	return reportedSize{s.GetStoreBytes() / 4096, s.GetServedBytes() / 4096, s.GetGrowRefused()}
}

// Each replica makes its store as large as the assignment says and reports it;
// hosts see more only when a later assignment says so, and never less.
func TestTheStoreGrowsFirstAndHostsSeeItLater(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, _ := growingHost(t)
		store := &sizedStub{blocks: 16, room: 1000}
		h.SetVolumeStore(store, store.grow)
		for _, step := range []struct {
			what string
			fact *control.AssignmentFact
			want reportedSize
			told bool // a heartbeat leaves at once
		}{
			{"a volume that was never made larger", replicaLine(2), reportedSize{16, 16, ""}, false},
			{"its stores are to have 64 blocks", withSizes(replicaLine(2), 16, 64), reportedSize{64, 16, ""}, true},
			{"the same again", withSizes(replicaLine(2), 16, 64), reportedSize{64, 16, ""}, false},
			{"every store has them", withSizes(replicaLine(2), 64, 64), reportedSize{64, 64, ""}, true},
			{"an earlier message, late", withSizes(replicaLine(2), 16, 64), reportedSize{64, 64, ""}, false},
			{"an assignment of an older epoch", withSizes(replicaLine(1), 128, 128), reportedSize{64, 64, ""}, false},
			{"r1 is the primary", withSizes(primaryLine(3), 64, 64), reportedSize{64, 64, ""}, false},
			{"its stores are to have 128 blocks", withSizes(primaryLine(3), 64, 128), reportedSize{128, 64, ""}, true},
		} {
			select {
			case <-h.reportNow:
			default:
			}
			h.applyFact(step.fact)
			synctest.Wait()
			if got := reported(h); got != step.want {
				t.Fatalf("%s: reported %+v, want %+v", step.what, got, step.want)
			}
			if told := len(h.reportNow) != 0; told != step.told {
				t.Fatalf("%s: a heartbeat at once: %v, want %v", step.what, told, step.told)
			}
		}
	})
}

// A store that cannot grow is reported with the reason and tried again; the
// volume goes on with the size it has.
func TestAStoreThatCannotGrowIsTriedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, ship := growingHost(t)
		store := &sizedStub{blocks: 16, room: 32}
		h.SetVolumeStore(store, store.grow)
		h.applyFact(withSizes(primaryLine(2), 16, 64))
		synctest.Wait()
		if got, want := reported(h), (reportedSize{16, 16, "the disk is full"}); got != want {
			t.Fatalf("reported %+v, want %+v", got, want)
		}
		if n := moves(h, ship); n != 1 {
			t.Fatalf("the primary took its role %d times, want once: hosts see no more than its store has", n)
		}
		first, start := store.tries(), time.Now()
		until(t, "two more tries", func() bool { return store.tries() == first+2 })
		if d := time.Since(start); d < growRetry {
			t.Fatalf("two more tries took %v, want one every %v", d, growRetry)
		}
		store.makeRoom(64)
		until(t, "the store to grow", func() bool { return store.NumBlocks() == 64 })
		synctest.Wait()
		if got, want := reported(h), (reportedSize{64, 16, ""}); got != want {
			t.Fatalf("with room: reported %+v, want %+v", got, want)
		}
		// Another size, for a store that has it: nothing is refused any more.
		h.applyFact(withSizes(primaryLine(2), 16, 80))
		synctest.Wait()
		h.applyFact(withSizes(primaryLine(2), 16, 32))
		synctest.Wait()
		if got, want := reported(h), (reportedSize{64, 16, ""}); got != want {
			t.Fatalf("asked for less than the store has: reported %+v, want %+v", got, want)
		}
	})
}

// moves is how often h moved its ship order: what a primary does after its
// store has the volume's size, and before it serves.
func moves(h *Host, ship *shipRebaser) int {
	h.applyMu.Lock()
	defer h.applyMu.Unlock()
	return ship.calls
}

// A replica that was away when its volume got larger is made the primary: it
// serves nothing until its store has what hosts were shown.
func TestAPrimaryHasTheSizeHostsSeeBeforeItServes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, ship := growingHost(t)
		store := &sizedStub{blocks: 16, room: 32}
		h.SetVolumeStore(store, store.grow)
		h.applyFact(withSizes(primaryLine(2), 64, 64))
		synctest.Wait()
		if n := moves(h, ship); n != 0 {
			t.Fatal("a primary whose store has 16 blocks took its role for a volume of 64")
		}
		if got, want := reported(h), (reportedSize{16, 64, "the disk is full"}); got != want {
			t.Fatalf("reported %+v, want %+v", got, want)
		}
		// The master hears that this primary does not serve, and can take another.
		until(t, "the report that it is unhealthy", func() bool { return h.buildReport().GetSlots()[0].GetUnhealthyReason() == UnhealthyRecoveryStalled })
		if n := moves(h, ship); n != 0 {
			t.Fatal("the primary took its role although its store is small")
		}
		store.makeRoom(64)
		until(t, "the primary to take its role", func() bool { return moves(h, ship) == 1 })
		if got, want := reported(h), (reportedSize{64, 64, ""}); got != want {
			t.Fatalf("reported %+v, want %+v", got, want)
		}
	})
}

// A replica whose store is being made larger, with prezero for the better part
// of an hour, is made the primary. It takes its role at once when the store has
// what hosts see, whatever it grows to; otherwise the grow is hurried.
func TestAPrimaryDoesNotWaitForPrezero(t *testing.T) {
	for _, c := range []struct {
		what         string
		shown, after uint32 // blocks that hosts see, and that the store has once r1 is the primary
	}{{"its store has what hosts see", 16, 16}, {"its store has less", 64, 128}} {
		t.Run(c.what, func(t *testing.T) {
			h, ship := growingHost(t)
			store := &sizedStub{blocks: 16, room: 1000, prezero: make(chan struct{}), begun: make(chan struct{}, 1)}
			h.SetVolumeStore(store, store.grow)
			ctx, cancel := waits.Deadline(t, context.Background(), 20*time.Second)
			defer cancel()
			h.applyFact(withSizes(replicaLine(2), uint64(c.shown), 128))
			if _, err := waits.Recv(ctx, "the store to grow", store.begun); err != nil {
				t.Fatal(err)
			}
			applied := make(chan struct{}, 1)
			go func() { h.applyFact(withSizes(primaryLine(3), uint64(c.shown), 128)); applied <- struct{}{} }()
			_, err := waits.Recv(ctx, "the assignment as the primary to be applied", applied)
			if c.after == 16 || err != nil {
				close(store.prezero) // nobody else does
			}
			if err != nil {
				t.Fatal(err)
			}
			if n := moves(h, ship); n != 1 {
				t.Fatalf("the primary took its role %d times, want once", n)
			}
			if got := store.NumBlocks(); c.after != 16 && got != c.after {
				t.Fatalf("the primary took its role with a store of %d blocks, want %d", got, c.after)
			}
		})
	}
}

// A store can have grown ahead of its volume before its process was started
// again. Until an assignment says how large the volume is, the master is told no
// size that hosts see: that of the store would be taken for it.
func TestNoServedSizeBeforeAnAssignment(t *testing.T) {
	for _, c := range []struct {
		what string
		fact *control.AssignmentFact
		want uint64
	}{
		{"the store is ahead of the volume", withSizes(replicaLine(2), 16, 64), 16},
		{"the volume was never made larger", replicaLine(2), 64},
		{"it is the primary of such a volume", primaryLine(2), 64},
	} {
		synctest.Test(t, func(t *testing.T) {
			h, _ := growingHost(t)
			store := &sizedStub{blocks: 64, room: 1000}
			h.SetVolumeStore(store, store.grow)
			if got, want := reported(h), (reportedSize{64, 0, ""}); got != want {
				t.Fatalf("%s: before an assignment: reported %+v, want %+v", c.what, got, want)
			}
			h.applyFact(c.fact)
			synctest.Wait()
			if got, want := reported(h), (reportedSize{64, c.want, ""}); got != want {
				t.Fatalf("%s: reported %+v, want %+v", c.what, got, want)
			}
		})
	}
}

// A host with a path to each replica takes the size of its disk from any of
// them. A replica that was away when the volume got larger does not make the
// disk small again, although its store is.
func TestAReplicaWithASmallerStoreTellsHostsTheSizeOfTheVolume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, _ := growingHost(t)
		store := &sizedStub{blocks: 16, room: 32}
		h.SetVolumeStore(store, store.grow)
		if got := h.VolumeBytes() / 4096; got != 16 {
			t.Fatalf("a volume that was never made larger: hosts are told %d blocks, want 16", got)
		}
		h.applyFact(withSizes(replicaLine(2), 64, 64))
		synctest.Wait()
		if got, blocks := h.VolumeBytes()/4096, store.VolumeBlocks(); got != 64 || blocks != 16 {
			t.Fatalf("hosts are told %d blocks, a rebuild is of %d; want 64 and 16", got, blocks)
		}
		if got, want := reported(h), (reportedSize{16, 64, "the disk is full"}); got != want {
			t.Fatalf("reported %+v, want %+v", got, want)
		}
	})
}

// An assignment may come before the store is open. A volume whose size is
// fixed gives the host no store: no size is reported, and the assignment is
// taken as before.
func TestTheSizesWaitForTheStore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, ship := growingHost(t)
		h.applyFact(withSizes(primaryLine(2), 16, 64))
		synctest.Wait()
		if got := reported(h); got != (reportedSize{}) {
			t.Fatalf("without a store: reported %+v", got)
		}
		if n := moves(h, ship); n != 1 {
			t.Fatalf("without a store the primary took its role %d times, want once", n)
		}
		store := &sizedStub{blocks: 32, room: 1000}
		h.SetVolumeStore(store, store.grow)
		if told, blocks := h.VolumeBytes()/4096, store.VolumeBlocks(); told != 16 || blocks != 16 {
			t.Fatalf("at once hosts are told %d blocks, and a rebuild is of %d; want 16", told, blocks)
		}
		synctest.Wait()
		if got, want := reported(h), (reportedSize{64, 16, ""}); got != want {
			t.Fatalf("reported %+v, want %+v", got, want)
		}
	})
}

// The master hears of a new size at once, not a heartbeat interval later.
func TestANewSizeIsReportedAtOnce(t *testing.T) {
	l := waits.Listen(t)
	srv := grpc.NewServer()
	sink := &heartbeatSink{got: make(chan struct{}, 1)}
	control.RegisterObservationServiceServer(srv, sink)
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(srv.Stop)
	h, err := New(Config{MasterAddr: l.Addr().String(), ServerID: "s1", VolumeID: "v1", ReplicaID: "r1", DataAddr: "127.0.0.1:19403", CtrlAddr: "127.0.0.1:19404", HeartbeatInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
	store := &sizedStub{blocks: 16, room: 64}
	h.SetVolumeStore(store, store.grow)
	h.Start()
	ctx, cancel := waits.Deadline(t, context.Background(), 30*time.Second)
	defer cancel()
	if _, err := waits.Recv(ctx, "the first heartbeat", sink.got); err != nil {
		t.Fatal(err)
	}
	h.applyFact(withSizes(replicaLine(2), 16, 64))
	if _, err := waits.Recv(ctx, "a heartbeat after the store grew", sink.got); err != nil {
		t.Fatal(err)
	}
}
