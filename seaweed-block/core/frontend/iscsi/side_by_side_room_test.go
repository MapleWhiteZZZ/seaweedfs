package iscsi

import (
	"errors"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// The data of the commands that run is bounded too. One command alone runs
// whatever its size.
func TestRunningCommandsAreBoundedByTheirData(t *testing.T) {
	ctx, cancel := waits.Deadline(t, t.Context(), 10*time.Second)
	defer cancel()
	r := newRunningCommands()
	r.begin(maxRunningBytes + 1)
	began := make(chan struct{})
	go func() { r.begin(1); close(began) }()
	if err := waits.Absent(ctx, "one more command", 50*time.Millisecond, func() bool {
		select {
		case <-began:
			return true
		default:
			return false
		}
	}); err != nil {
		t.Fatal(err)
	}
	r.end(maxRunningBytes + 1)
	if err := waits.Closed(ctx, "the next command", began); err != nil {
		t.Fatal(err)
	}
	r.begin(maxRunningBytes - 1) // together they have just as much as may run
	r.end(maxRunningBytes - 1)
	r.end(1)
	r.wait()
}

// oneWayConn receives, and cannot send.
type oneWayConn struct{ net.Conn }

var errOneWay = errors.New("no way back")

func (oneWayConn) Write([]byte) (int, error) { return 0, errOneWay }

// An answer that cannot be sent leaves the initiator waiting for it, whatever
// comes after. The session ends, so that the initiator logs in again.
func TestAnAnswerThatCannotBeSentEndsTheSession(t *testing.T) {
	ctx, cancel := waits.Deadline(t, t.Context(), 10*time.Second)
	defer cancel()
	initiator, target := net.Pipe()
	defer initiator.Close()
	s := newSession(oneWayConn{target}, nil, nil, "v1", HandlerConfig{}, NegotiableConfig{}, 0, nil, nil, nil)
	s.state, s.negResult.SessionType = SessionFullFeature, SessionTypeNormal
	s.handler = NewSCSIHandler(HandlerConfig{Backend: testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"})})
	ended := make(chan error, 1)
	go func() { ended <- s.fullFeatureLoop(ctx) }()
	ready := &PDU{}
	ready.SetOpcode(OpSCSICmd)
	ready.SetOpSpecific1(FlagF)
	if err := WritePDU(initiator, ready); err != nil {
		t.Fatal(err)
	}
	if _, err := waits.Recv(ctx, "the end of the session", ended); err != nil {
		t.Fatal(err)
	}
	s.running.wait()
	if err := s.failure(); !errors.Is(err, errOneWay) {
		t.Fatalf("the session ends with %v", err)
	}
}
