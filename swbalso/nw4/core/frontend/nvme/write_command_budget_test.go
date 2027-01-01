package nvme

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
)

type expiredDispatchBackend struct {
	frontend.Backend
	deadline time.Time
	calls    int
}

func (b *expiredDispatchBackend) Write(ctx context.Context, _ int64, _ []byte) (int, error) {
	b.calls++
	b.deadline, _ = ctx.Deadline()
	if ctx.Err() == context.DeadlineExceeded {
		return 0, frontend.ErrBackendBusy
	}
	return 512, nil
}
func TestSessionWriteBudgetIncludesDispatchQueue(t *testing.T) {
	b := &expiredDispatchBackend{Backend: testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"})}
	s := &Session{handler: NewIOHandler(HandlerConfig{Backend: b}), respCh: make(chan *response, 1), done: make(chan struct{})}
	arrived := time.Now().Add(-5 * time.Second)
	req := &Request{payload: make([]byte, 512), receivedAt: arrived, dispatchReadyAt: time.Now()}
	req.capsule.OpCode = ioWrite
	req.capsule.NSID = 1
	s.handleWrite(context.Background(), req)
	resp := <-s.respCh
	if b.calls != 1 || !b.deadline.Equal(arrived.Add(frontend.WriteCommandBudget)) || resp.resp.Status != MakeStatusField(SCTGeneric, SCNamespaceNotReady, false) {
		t.Fatalf("deadline=%v status=%#x calls=%d", b.deadline, resp.resp.Status, b.calls)
	}
}

// An already-issued write is joined even if its deadline passes. A subsequent
// FUA wait may return deadline exceeded, but must not turn transient expiry
// into a permanent device error. Physical failures still win.
type joinedBudgetBackend struct {
	frontend.Backend
	fua, physical bool
}

func (b *joinedBudgetBackend) result(ctx context.Context) error {
	if b.physical {
		return errors.Join(errors.New("physical fsync failure"), ctx.Err())
	}
	return fmt.Errorf("durability wait: %w", ctx.Err())
}
func (b *joinedBudgetBackend) Write(ctx context.Context, _ int64, p []byte) (int, error) {
	<-ctx.Done()
	if b.fua {
		return len(p), nil
	}
	return 0, b.result(ctx)
}
func (b *joinedBudgetBackend) Sync(ctx context.Context) error { return b.result(ctx) }
func TestSessionWriteBudgetDeadlineIsRetryableIncludingFUA(t *testing.T) {
	for _, fua := range []bool{false, true} {
		for _, physical := range []bool{false, true} {
			t.Run(fmt.Sprintf("fua=%t/physical=%t", fua, physical), func(t *testing.T) {
				b := &joinedBudgetBackend{Backend: testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"}), fua: fua, physical: physical}
				s := &Session{handler: NewIOHandler(HandlerConfig{Backend: b}), respCh: make(chan *response, 1), done: make(chan struct{})}
				ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
				defer cancel()
				req := &Request{payload: make([]byte, 512)}
				req.capsule.OpCode = ioWrite
				req.capsule.NSID = 1
				if fua {
					req.capsule.D12 |= 1 << 30
				}
				s.handleWrite(ctx, req)
				got := (<-s.respCh).resp.Status
				want := MakeStatusField(SCTGeneric, SCNamespaceNotReady, false)
				if physical {
					want = MakeStatusField(SCTGeneric, SCInternalError, true)
				}
				if got != want {
					t.Fatalf("completion=%#x want%#x", got, want)
				}
			})
		}
	}
}

// replicaHoldBackend records from when on each write and sync may be held for
// the volume's replicas.
type replicaHoldBackend struct {
	frontend.Backend
	from []time.Time
}

func (b *replicaHoldBackend) note(ctx context.Context) error {
	from, _ := frontend.ReplicaHoldArrival(ctx)
	b.from = append(b.from, from)
	return nil
}
func (b *replicaHoldBackend) Write(ctx context.Context, _ int64, p []byte) (int, error) {
	return len(p), b.note(ctx)
}
func (b *replicaHoldBackend) Sync(ctx context.Context) error { return b.note(ctx) }
func (b *replicaHoldBackend) DiscardUnit() uint32            { return 512 }
func (b *replicaHoldBackend) Discard(ctx context.Context, _ []frontend.ByteRange) error {
	return b.note(ctx)
}

// INV-FE-REPLICA-HOLD-001: a session runs its I/O commands beside each other, so
// each write and flush may wait for the replicas, from its own arrival on.
func TestSessionLetsWritesAndFlushesWaitForReplicas(t *testing.T) {
	arrived := time.Now().Add(-5 * time.Second)
	for _, c := range []struct {
		name  string
		op    uint8
		d12   uint32
		calls int
	}{{"write", ioWrite, 0, 1}, {"write with FUA", ioWrite, 1 << 30, 2}, {"flush", ioFlush, 0, 1}, {"discard", ioDatasetManagement, 0, 1}} {
		t.Run(c.name, func(t *testing.T) {
			b := &replicaHoldBackend{Backend: testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"})}
			s := &Session{ctrl: newAdminController(1, "nqn.test", "nqn.host", "v1"), handler: NewIOHandler(HandlerConfig{Backend: b}), respCh: make(chan *response, 1), done: make(chan struct{})}
			req := &Request{payload: make([]byte, 512), receivedAt: arrived}
			req.capsule.OpCode, req.capsule.NSID, req.capsule.D12 = c.op, 1, c.d12
			if c.op == ioDatasetManagement {
				req.capsule.D11, req.payload = 1<<2, make([]byte, discardRangeSize)
			}
			s.dispatchIO(context.Background(), req)
			if resp := <-s.respCh; resp.resp.Status != 0 || len(b.from) != c.calls {
				t.Fatalf("status=%#x after %d calls, want %d", resp.resp.Status, len(b.from), c.calls)
			}
			for _, from := range b.from {
				if !from.Equal(arrived) {
					t.Fatalf("held from %v, want the arrival %v", from, arrived)
				}
			}
		})
	}
}
