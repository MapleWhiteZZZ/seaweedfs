package iscsi_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
	"github.com/seaweedfs/seaweed-block/core/frontend/iscsi"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

const (
	stopBlocks   = 64
	stopAdmitted = 16 // of the 32 writes in flight, those past the gate
)

// stopView is a healthy projection. Once armed, it holds the next stopAdmitted calls.
// A write makes one when its backend has admitted it, and a stop waits for it from then on.
type stopView struct {
	epoch  uint64
	armed  atomic.Bool
	inside atomic.Int64
	goOn   waits.Event
}

func (v *stopView) Projection() frontend.Projection {
	if v.armed.Load() && v.inside.Add(1) <= stopAdmitted {
		<-v.goOn.Done()
	}
	return frontend.Projection{VolumeID: "v1", ReplicaID: "r1", Epoch: v.epoch, EndpointVersion: 1, Healthy: true}
}

// lateWrites holds all but the first stopAdmitted writes ahead of the gate.
type lateWrites struct {
	frontend.Backend
	came atomic.Int64
	goOn waits.Event
}

func (b *lateWrites) Write(ctx context.Context, off int64, p []byte) (int, error) {
	if b.came.Add(1) > stopAdmitted {
		<-b.goOn.Done()
	}
	return b.Backend.Write(ctx, off, p)
}

// openStopVolume opens the volume of the fixture in a folder of its own, so that all
// its data comes from the store.
func openStopVolume(ctx context.Context, t *testing.T, fixture *testutil.LayoutFixture, view *stopView) (*durable.DurableProvider, frontend.Backend) {
	t.Helper()
	cfg := durable.ProviderConfig{
		Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(),
		BlockSize: 4096, NumBlocks: stopBlocks, ChunkBlocks: 16,
	}
	fixture.Configure(&cfg)
	p, err := durable.NewDurableProvider(cfg, view)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if _, err := p.RecoverVolume(ctx, "v1"); err != nil {
		t.Fatal(err)
	}
	b, err := p.Open(ctx, "v1")
	if err != nil {
		t.Fatal(err)
	}
	return p, b
}

// A planned stop comes while a session has 32 writes in flight. 16 are past the gate of
// the volume: the stop waits for them, they are answered, and the image that the next
// holder opens has them. The gate shuts ahead of the other 16: their host is told to
// come again, and the image has none of them.
func TestAPlannedStopWith32WritesInFlight(t *testing.T) {
	const writes = 32
	ctx, cancel := waits.Deadline(t, t.Context(), 30*time.Second)
	defer cancel()
	fixture := testutil.NewLayoutFixture(t, "v1", stopBlocks, 16)
	view := &stopView{epoch: 1}
	p, volume := openStopVolume(ctx, t, fixture, view)
	b := &lateWrites{Backend: volume}
	tg, addr := startTarget(t, iscsi.TargetConfig{
		Provider: testback.NewStaticProvider(b), Logger: log.New(io.Discard, "", 0),
		Handler: iscsi.HandlerConfig{BlockSize: 4096, VolumeSize: stopBlocks * 4096},
	})
	t.Cleanup(func() { view.goOn.Mark(); b.goOn.Mark(); _ = tg.Close() })
	content := func(i int) []byte { return bytes.Repeat([]byte{byte(i + 1)}, 4096) }

	cli := dialAndLogin(t, addr)
	view.armed.Store(true)
	block := map[uint32]int{}
	for i := range writes {
		block[sendCommand(t, cli, writeCDB10(uint32(i), 1), 1, content(i), 0)] = i
	}
	if err := waits.Poll(ctx, "32 writes in flight", time.Millisecond, func(context.Context) (bool, error) {
		return b.came.Load() == writes && view.inside.Load() == stopAdmitted, nil
	}); err != nil {
		t.Fatalf("%v: %d came, %d are past the gate", err, b.came.Load(), view.inside.Load())
	}

	stopped := make(chan error, 1)
	go func() { _, _, err := p.DetachVolume(ctx, "v1"); stopped <- err }()
	admits := volume.(interface{ AdmitsIO() error }).AdmitsIO
	if err := waits.Poll(ctx, "the stop shutting the gate", time.Millisecond, func(context.Context) (bool, error) {
		return errors.Is(admits(), frontend.ErrNotReady), nil
	}); err != nil {
		t.Fatal(err)
	}
	b.goOn.Mark()
	if err := waits.Absent(ctx, "the end of the stop beside the writes past the gate", 200*time.Millisecond, func() bool { return len(stopped) != 0 }); err != nil {
		t.Error(err)
	}
	view.goOn.Mark()
	status := map[int]uint8{}
	for tag, p := range answers(t, cli, writes) {
		i, sent := block[tag]
		if !sent {
			t.Fatalf("an answer for task %d, which is not in flight", tag)
		}
		status[i] = p.SCSIStatusByte()
	}
	if got, err := waits.Recv(ctx, "the stop", stopped); err != nil || got != nil {
		t.Fatalf("the stop: %v, %v", got, err)
	}

	_, next := openStopVolume(ctx, t, fixture, &stopView{epoch: 2})
	good := 0
	for i := range writes {
		want := make([]byte, 4096)
		switch status[i] {
		case iscsi.StatusGood:
			good++
			want = content(i)
		case iscsi.StatusBusy:
		default:
			t.Errorf("write %d: status %#x, want GOOD or BUSY", i, status[i])
			continue
		}
		got := make([]byte, 4096)
		if _, err := next.Read(ctx, int64(i)*4096, got); err != nil || !bytes.Equal(got, want) {
			t.Errorf("write %d had status %#x, and the image has %x (%v), want %x", i, status[i], got[:4], err, want[:4])
		}
	}
	if good != stopAdmitted {
		t.Errorf("%d writes are answered, want the %d past the gate", good, stopAdmitted)
	}
}
