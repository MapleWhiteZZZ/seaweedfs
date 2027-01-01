package volume

import (
	"context"
	"fmt"
	"io"
	"log"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// attachMaster is a master that sends the facts it is given and keeps the last
// heartbeat.
type attachMaster struct {
	control.UnimplementedAssignmentServiceServer
	control.UnimplementedObservationServiceServer
	facts chan *control.AssignmentFact
	// streams of assignments
	started, ended atomic.Int32

	mu   sync.Mutex
	slot *control.HeartbeatSlot
}

func (m *attachMaster) SubscribeAssignments(_ *control.SubscribeRequest, stream control.AssignmentService_SubscribeAssignmentsServer) error {
	m.started.Add(1)
	defer m.ended.Add(1)
	for {
		select {
		case f := <-m.facts:
			if err := stream.Send(f); err != nil {
				return err
			}
		case <-stream.Context().Done():
			return nil
		}
	}
}

func (m *attachMaster) ReportHeartbeat(_ context.Context, r *control.HeartbeatReport) (*control.HeartbeatAck, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.slot = r.GetSlots()[0]
	return &control.HeartbeatAck{}, nil
}

// reported is what the last heartbeat says of the attachment.
func (m *attachMaster) reported() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	switch {
	case m.slot == nil:
		return "no heartbeat"
	case m.slot.AttachmentInForce == nil:
		return "not said"
	}
	return fmt.Sprint(m.slot.GetAttachmentInForce())
}

// fakeGate is a frontend whose record is in force at once.
type fakeGate struct {
	mu     sync.Mutex
	got    []string
	number uint64
}

func (g *fakeGate) SetAttachment(node string, number uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.got, g.number = append(g.got, fmt.Sprintf("%s/%d", node, number)), number
}

func (g *fakeGate) AttachmentInForce() uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.number
}

func (g *fakeGate) records() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return fmt.Sprint(g.got)
}

// startAttachHost runs replica r1 against m. Its next regular heartbeat is an
// hour away, so a second one is one that a change asked for.
func startAttachHost(t *testing.T, gates bool) (*attachMaster, *Host, func(what, want string, got func() string)) {
	t.Helper()
	l := waits.Listen(t)
	srv := grpc.NewServer()
	m := &attachMaster{facts: make(chan *control.AssignmentFact)}
	control.RegisterAssignmentServiceServer(srv, m)
	control.RegisterObservationServiceServer(srv, m)
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(srv.Stop)
	h, err := New(Config{MasterAddr: l.Addr().String(), ServerID: "s1", VolumeID: "v1", ReplicaID: "r1", GatesAttachment: gates,
		DataAddr: "127.0.0.1:19303", CtrlAddr: "127.0.0.1:19304", HeartbeatInterval: time.Hour, Logger: log.New(io.Discard, "", 0)})
	if err != nil {
		t.Fatal(err)
	}
	h.Start()
	t.Cleanup(func() { _ = h.Close() })
	return m, h, func(what, want string, got func() string) {
		t.Helper()
		ctx, cancel := waits.Deadline(t, t.Context(), 30*time.Second)
		defer cancel()
		if err := waits.Poll(ctx, what, 5*time.Millisecond, func(context.Context) (bool, error) {
			if g := got(); g != want {
				return false, fmt.Errorf("it is %s, want %s", g, want)
			}
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}

// factOf makes another replica the primary: a replica learns the node of the
// volume before it becomes the primary itself.
func factOf(r *control.NodeAttachment) *control.AssignmentFact {
	return &control.AssignmentFact{VolumeId: "v1", ReplicaId: "r2", ServerId: "s2", Epoch: 1, EndpointVersion: 1, AttachedNode: r}
}

func TestTheFrontendGetsTheAttachmentOfEveryFact(t *testing.T) {
	m, h, eventually := startAttachHost(t, true)
	eventually("the first heartbeat, before any fact", "0", m.reported)
	m.facts <- factOf(&control.NodeAttachment{NodeId: "node-a", Number: 3})
	// The frontend comes up after the first fact, as a process does that reads
	// a long log.
	eventually("the host's record", "node-a 3", func() string {
		h.attachment.mu.Lock()
		defer h.attachment.mu.Unlock()
		return fmt.Sprint(h.attachment.node, " ", h.attachment.number)
	})
	gate := &fakeGate{}
	h.SetAttachmentGate(gate)
	if got := gate.records(); got != "[node-a/3]" {
		t.Fatalf("a frontend that comes up later gets %s", got)
	}
	m.facts <- factOf(&control.NodeAttachment{NodeId: "node-a", Number: 3}) // the same: nothing to do
	m.facts <- factOf(&control.NodeAttachment{Number: 4})
	eventually("the frontend after the detach", "[node-a/3 /4]", gate.records)
	eventually("the heartbeat after the detach", "4", m.reported)
	m.facts <- factOf(nil)
	eventually("the frontend without a record", "[node-a/3 /4 /0]", gate.records)
	// The last word counts, also if its number is not above the one before: the
	// records of blockmaster may have been lost.
	m.facts <- factOf(&control.NodeAttachment{NodeId: "node-a", Number: 2})
	m.facts <- factOf(&control.NodeAttachment{NodeId: "node-b", Number: 2})
	m.facts <- factOf(&control.NodeAttachment{NodeId: "node-c", Number: 1})
	eventually("the frontend after other records", "[node-a/3 /4 /0 node-a/2 node-b/2 node-c/1]", gate.records)
}

// waitingWrite is a frontend with a write of the node before that waits for the
// volume to become ready here, as one does in the store. It lands if this replica
// becomes the primary before its time is up.
type waitingWrite struct {
	fakeGate
	primary func() bool
	left    int // how many more looks the write waits
	landed  bool
}

func (w *waitingWrite) AttachmentInForce() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.left > 0 {
		w.left--
		w.landed = w.landed || w.primary()
		return 0
	}
	return w.number
}

// The next node has been writing through the primary r2. A replica that still has
// a login of the node before takes over only when that node's last command has
// ended.
func TestAReplicaBecomesThePrimaryAfterTheLastCommandOfTheNodeBefore(t *testing.T) {
	m, h, eventually := startAttachHost(t, true)
	primary := func() bool {
		h.ownAssignmentMu.Lock()
		defer h.ownAssignmentMu.Unlock()
		return h.ownAssignmentEpoch != 0
	}
	w := &waitingWrite{primary: primary, left: 20}
	h.SetAttachmentGate(w)
	next := factOf(&control.NodeAttachment{NodeId: "node-b", Number: 3})
	next.ReplicaId, next.ServerId, next.Epoch = "r1", "s1", 2
	m.facts <- next
	eventually("r1 is the primary", "true", func() string { return fmt.Sprint(primary()) })
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.landed || w.left > 0 {
		t.Fatalf("r1 became the primary while a write of the node before was waiting: %d looks left, landed: %v", w.left, w.landed)
	}
}

// A command that never ends keeps the replica from becoming the primary, but not
// from hearing of the next one: the stream ends, and a new one starts.
func TestACommandThatDoesNotEndKeepsTheRoleAway(t *testing.T) {
	t.Parallel()
	m, h, eventually := startAttachHost(t, true)
	h.SetAttachmentGate(&waitingWrite{primary: func() bool { return false }, left: 1 << 30})
	next := factOf(&control.NodeAttachment{NodeId: "node-b", Number: 3})
	next.ReplicaId, next.ServerId, next.Epoch = "r1", "s1", 2
	m.facts <- next
	eventually("the streams of r1", "2 started, 1 ended", func() string {
		return fmt.Sprintf("%d started, %d ended", m.started.Load(), m.ended.Load())
	})
	h.ownAssignmentMu.Lock()
	defer h.ownAssignmentMu.Unlock()
	if h.ownAssignmentEpoch != 0 {
		t.Fatal("r1 became the primary while a command of the node before was running")
	}
}

func TestAFrontendWithoutTheGateSaysSo(t *testing.T) {
	m, _, eventually := startAttachHost(t, false)
	eventually("the first heartbeat", "not said", m.reported)
}
