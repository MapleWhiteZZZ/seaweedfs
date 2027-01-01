package frontend_test

import (
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/iscsi"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
)

// syncCounter is a backend that only counts its Syncs, which fail.
type syncCounter struct {
	frontend.Backend
	through bool
	syncs   int
}

func (b *syncCounter) WriteThrough() bool { return b.through }

func (b *syncCounter) Write(_ context.Context, _ int64, p []byte) (int, error) { return len(p), nil }

func (b *syncCounter) Sync(context.Context) error { b.syncs++; return errors.New("no disk") }

// A FUA write waits for one Sync. The write of a volume that writes through
// has had it: no second one follows.
func TestAFUAWriteIsSyncedOnce(t *testing.T) {
	for _, through := range []bool{false, true} {
		want := 1
		if through {
			want = 0
		}
		b := &syncCounter{through: through}
		r := iscsi.NewSCSIHandler(iscsi.HandlerConfig{Backend: b}).HandleCommand(t.Context(), [16]byte{0x2a, 0x08, 8: 1}, make([]byte, 4096))
		if b.syncs != want || (r.AsError() == nil) != through {
			t.Errorf("iSCSI, write-through %t: %d more syncs, %v; want %d", through, b.syncs, r.AsError(), want)
		}
		b = &syncCounter{through: through}
		n := nvme.NewIOHandler(nvme.HandlerConfig{Backend: b}).Handle(t.Context(), nvme.IOCommand{Opcode: 0x01, NSID: 1, NLB: 1, FUA: true, Data: make([]byte, 4096)})
		if b.syncs != want || (n.SC == nvme.SCSuccess) != through {
			t.Errorf("NVMe, write-through %t: %d more syncs, %+v; want %d", through, b.syncs, n, want)
		}
	}
}
