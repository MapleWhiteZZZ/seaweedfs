package master

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/authority"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// attachMaster is a blockmaster with a published volume, vol-rf3.
func attachMaster(t *testing.T) *services {
	t.Helper()
	h := newTestMasterWithControllerConfig(t, t.TempDir(), authority.TopologyControllerConfig{ExpectedSlotsPerVolume: 3})
	t.Cleanup(func() { closeTestMaster(t, h) })
	rf3Primary(t, h)
	return newServices(h)
}

func attachVol(s *services, node string) error {
	_, err := s.AttachVolume(context.Background(), &control.AttachVolumeRequest{VolumeId: "vol-rf3", NodeId: node})
	return err
}

func detachVol(s *services, node string) error {
	_, err := s.DetachVolume(context.Background(), &control.DetachVolumeRequest{VolumeId: "vol-rf3", NodeId: node})
	return err
}

// One node has the volume at a time. Only its own detach takes it away: a late
// or repeated one of the node before leaves the next node alone.
func TestAVolumeIsAttachedToOneNode(t *testing.T) {
	s := attachMaster(t)
	want := func(step, node string, number uint64) {
		t.Helper()
		if got := s.host.nodes.vols["vol-rf3"]; got != (nodeAttachment{Node: node, Number: number}) {
			t.Fatalf("%s: the record is %+v; want node %q, number %d", step, got, node, number)
		}
	}
	ok := func(step string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", step, err)
		}
	}
	ok("detach before any attach", detachVol(s, "node-a"))
	ok("detach from any node before any attach", detachVol(s, ""))
	if _, had := s.host.nodes.vols["vol-rf3"]; had {
		t.Fatal("a detach made a record for a volume that had none")
	}
	ok("attach a", attachVol(s, "node-a"))
	want("attach a", "node-a", 1)
	ok("attach a again", attachVol(s, "node-a"))
	want("attach a again", "node-a", 1)
	if err := attachVol(s, "node-b"); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("attach b while a has the volume: %v; want FailedPrecondition", err)
	}
	want("attach b refused", "node-a", 1)
	ok("detach a", detachVol(s, "node-a"))
	want("detach a", "", 2)
	ok("detach a again", detachVol(s, "node-a"))
	want("detach a again", "", 2)
	ok("attach b", attachVol(s, "node-b"))
	want("attach b", "node-b", 3)
	ok("late detach a", detachVol(s, "node-a"))
	want("late detach a", "node-b", 3)
	ok("detach any", detachVol(s, ""))
	want("detach any", "", 4)
}

func TestAttachVolumeChecksItsRequest(t *testing.T) {
	s := attachMaster(t)
	ctx := context.Background()
	for _, c := range []struct {
		volume, node string
		want         codes.Code
	}{{"", "node-a", codes.InvalidArgument}, {"vol-rf3", "", codes.InvalidArgument}, {"no-such", "node-a", codes.NotFound}} {
		if _, err := s.AttachVolume(ctx, &control.AttachVolumeRequest{VolumeId: c.volume, NodeId: c.node}); status.Code(err) != c.want {
			t.Errorf("attach %q to %q: %v; want %v", c.volume, c.node, err, c.want)
		}
	}
	if _, err := s.DetachVolume(ctx, &control.DetachVolumeRequest{NodeId: "node-a"}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("detach without a volume: %v; want InvalidArgument", err)
	}
	if _, err := s.DetachVolume(ctx, &control.DetachVolumeRequest{VolumeId: "no-such", NodeId: "node-a"}); err != nil {
		t.Errorf("detach of a volume that is gone: %v; want success", err)
	}
}

// A restarted blockmaster knows the node and goes on counting, also past the
// number of a volume that is deleted.
func TestNodeAttachmentsOutliveARestart(t *testing.T) {
	dir := t.TempDir()
	load := func() *nodeAttachments {
		t.Helper()
		a, err := loadNodeAttachments(dir)
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	a := load()
	must(a.attach("v1", "node-a"))
	must(a.attach("v2", "node-a"))
	must(a.detach("v2", "node-a"))
	a = load()
	if a.vols["v1"] != (nodeAttachment{"node-a", 1}) || a.vols["v2"] != (nodeAttachment{"", 3}) {
		t.Fatalf("after a restart: %+v", a.vols)
	}
	must(a.forget("v2"))
	a = load()
	if _, had := a.vols["v2"]; had {
		t.Fatal("the record of a deleted volume is there again")
	}
	must(a.attach("v2", "node-b"))
	if got := a.vols["v2"].Number; got != 4 {
		t.Fatalf("a new volume of the same name begins with number %d; want 4, one never given before", got)
	}
}

func TestDeletingAVolumeForgetsItsNode(t *testing.T) {
	h := newTestMaster(t, t.TempDir())
	defer closeTestMaster(t, h)
	s := newServices(h)
	if _, err := s.CreateVolume(context.Background(), &control.CreateVolumeRequest{VolumeId: "pvc-a", SizeBytes: 1 << 20, ReplicationFactor: 1}); err != nil {
		t.Fatal(err)
	}
	if err := h.nodes.attach("pvc-a", "node-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DeleteVolume(context.Background(), &control.DeleteVolumeRequest{VolumeId: "pvc-a"}); err != nil {
		t.Fatal(err)
	}
	if r, had := h.nodes.vols["pvc-a"]; had {
		t.Fatalf("the deleted volume still has the record %+v", r)
	}
}

// What is not stored is not answered, and the same call can be made again.
func TestAnAttachmentThatIsNotStoredIsNotGiven(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "store")
	a, err := loadNodeAttachments(dir) // the directory is not there yet
	if err != nil {
		t.Fatal(err)
	}
	if err := a.attach("v1", "node-a"); err == nil {
		t.Fatal("an attach that could not be stored succeeded")
	}
	if len(a.vols) != 0 {
		t.Fatalf("it left %+v", a.vols)
	}
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := a.attach("v1", "node-a"); err != nil {
		t.Fatalf("the same attach again: %v", err)
	}
}

func TestDamagedNodeAttachmentsStopTheStart(t *testing.T) {
	for _, body := range []string{"{", `{"last":1,"volumes":{"v1":{"node":"a","number":2}}}`, `{"last":1,"volumes":{"v1":{"node":"a"}}}`} {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, nodeAttachmentFile), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := loadNodeAttachments(dir); err == nil {
			t.Errorf("%s was accepted", body)
		}
	}
}
