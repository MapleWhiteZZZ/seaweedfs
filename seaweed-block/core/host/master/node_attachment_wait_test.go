package master

import (
	"context"
	"testing"
	"time"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// attachRig is a running blockmaster with vol-rf3, whose primary is r1 on
// node-a, and a client of it.
type attachRig struct {
	t    *testing.T
	s    *services
	ctx  context.Context
	conn *grpc.ClientConn
}

func newAttachRig(t *testing.T) *attachRig {
	t.Helper()
	s := attachMaster(t)
	s.host.nodes.last = 0 // the numbers of the test begin at 1
	conn, err := grpc.NewClient(s.host.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := waits.Deadline(t, t.Context(), time.Minute)
	t.Cleanup(func() { cancel(); _ = conn.Close() })
	return &attachRig{t, s, ctx, conn}
}

// beat is a heartbeat of a replica whose frontend goes by attachment number.
func (r *attachRig) beat(server, replica string, number uint64) {
	r.t.Helper()
	if _, err := control.NewObservationServiceClient(r.conn).ReportHeartbeat(r.ctx, &control.HeartbeatReport{
		ReadsLevel: 1, ServerId: server, SentAt: timestamppb.Now(), Reachable: true, Eligible: true,
		Slots: []*control.HeartbeatSlot{{VolumeId: "vol-rf3", ReplicaId: replica, DataAddr: "127.0.0.1:19101", CtrlAddr: "127.0.0.1:19102",
			Reachable: true, ReadyForPrimary: true, Eligible: true, AttachmentInForce: &number}},
	}); err != nil {
		r.t.Fatal(err)
	}
}

func (r *attachRig) attach(ctx context.Context, node string) error {
	_, err := control.NewLifecycleServiceClient(r.conn).AttachVolume(ctx, &control.AttachVolumeRequest{VolumeId: "vol-rf3", NodeId: node})
	return err
}

// An attach is answered only when the frontend of the primary goes by this very
// record: not by an older one, and not by the word of another replica.
func TestAttachWaitsForThePrimarysFrontend(t *testing.T) {
	r := newAttachRig(t)
	stream, err := control.NewAssignmentServiceClient(r.conn).SubscribeAssignments(r.ctx, &control.SubscribeRequest{VolumeId: "vol-rf3", ReplicaId: "r1", ServerId: "node-a"})
	if err != nil {
		t.Fatal(err)
	}
	first, err := stream.Recv()
	if err != nil || first.GetAttachedNode() != nil {
		t.Fatalf("the first assignment: %v, %v; want one without a node", first, err)
	}
	r.beat("node-a", "r1", 0)
	answer := make(chan error, 1)
	go func() { answer <- r.attach(r.ctx, "node-a") }()
	fact, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if n := fact.GetAttachedNode(); n.GetNodeId() != "node-a" || n.GetNumber() != 1 || fact.GetEpoch() != first.GetEpoch() || fact.GetEndpointVersion() != first.GetEndpointVersion() {
		t.Fatalf("after the attach the primary gets %v; want node-a, number 1, in the same generation as %v", fact, first)
	}
	r.beat("node-b", "r2", 1)
	if err := waits.Absent(r.ctx, "an answer before the primary goes by the record", 4*attachPoll, func() bool { return len(answer) > 0 }); err != nil {
		t.Fatal(err)
	}
	r.beat("node-a", "r1", 1)
	if err, late := waits.Recv(r.ctx, "the answer of the attach", answer); err != nil || late != nil {
		t.Fatalf("attach: %v, %v", err, late)
	}
}

// A primary that does not confirm holds up the attach, and nothing else: the
// volume can be detached from a node that is taken down, and then from the next.
func TestDetachDoesNotWaitForThePrimary(t *testing.T) {
	r := newAttachRig(t)
	r.beat("node-a", "r1", 0)
	short := func(node string) error {
		ctx, cancel := context.WithTimeout(r.ctx, 4*attachPoll)
		defer cancel()
		_, err := r.s.AttachVolume(ctx, &control.AttachVolumeRequest{VolumeId: "vol-rf3", NodeId: node})
		return err
	}
	for i, node := range []string{"node-a", "node-b"} {
		if err := short(node); status.Code(err) != codes.Unavailable {
			t.Fatalf("attach to %s: %v; want Unavailable", node, err)
		}
		if err := detachVol(r.s, node); err != nil {
			t.Fatalf("detach from %s: %v", node, err)
		}
		if got := r.s.host.nodes.wire("vol-rf3"); got.GetNodeId() != "" || got.GetNumber() != uint64(2*i+2) {
			t.Fatalf("after the detach from %s the record is %v", node, got)
		}
	}
}

// A detach during the attach ends the attach.
func TestAnAttachThatIsDetachedFails(t *testing.T) {
	r := newAttachRig(t)
	r.beat("node-a", "r1", 0)
	answer := make(chan error, 1)
	go func() { answer <- r.attach(r.ctx, "node-a") }()
	if err := waits.Poll(r.ctx, "the record of node-a", time.Millisecond, func(context.Context) (bool, error) {
		return r.s.host.nodes.wire("vol-rf3").GetNodeId() == "node-a", nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := detachVol(r.s, "node-a"); err != nil {
		t.Fatal(err)
	}
	if err, late := waits.Recv(r.ctx, "the answer of the attach", answer); late != nil || status.Code(err) != codes.Aborted {
		t.Fatalf("attach: %v, %v; want Aborted", err, late)
	}
}
