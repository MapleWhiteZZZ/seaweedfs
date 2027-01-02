package nvme_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// refusingBackend fails every operation once refuse gave it an error.
type refusingBackend struct {
	*testback.RecordingBackend
	writeThrough bool
	err          atomic.Pointer[error]
}

func newRefusingBackend(writeThrough bool) *refusingBackend {
	b := &refusingBackend{RecordingBackend: testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"}), writeThrough: writeThrough}
	b.refuse(nil)
	return b
}

func (b *refusingBackend) refuse(err error)                                  { b.err.Store(&err) }
func (b *refusingBackend) Read(context.Context, int64, []byte) (int, error)  { return 0, *b.err.Load() }
func (b *refusingBackend) Write(context.Context, int64, []byte) (int, error) { return 0, *b.err.Load() }
func (b *refusingBackend) Sync(context.Context) error                        { return *b.err.Load() }
func (b *refusingBackend) WriteThrough() bool                                { return b.writeThrough }

// startTargetWith starts a target with cfg for volume v1. The caller closes it.
func startTargetWith(t *testing.T, cfg nvme.TargetConfig) (*nvme.Target, string) {
	t.Helper()
	cfg.ListenerFactory = func(nvme.Transport, string) (net.Listener, error) { return waits.Listen(t), nil }
	cfg.SubsysNQN, cfg.VolumeID = "nqn.2026-04.example.v3:subsys", "v1"
	tg := nvme.NewTarget(cfg)
	addr, err := tg.Start()
	if err != nil {
		t.Fatal(err)
	}
	return tg, addr
}

// refusedIO sends one I/O command. It returns the status, or the error of the
// connection.
func refusedIO(t *testing.T, cli *nvmeClient, opcode uint8) (uint16, error) {
	t.Helper()
	_ = cli.io.SetDeadline(time.Now().Add(5 * time.Second))
	cmd := nvme.CapsuleCommand{OpCode: opcode, NSID: 1, CID: 77}
	var err error
	if opcode == 0x01 { // a write: its data in the capsule
		err = cli.ioW.SendWithData(0x4, 0, &cmd, 64, make([]byte, nvme.DefaultBlockSize))
	} else {
		err = cli.ioW.SendHeaderOnly(0x4, &cmd, 64)
	}
	if err != nil {
		t.Fatal(err)
	}
	ch, err := cli.ioR.Dequeue()
	if err != nil {
		return 0, err
	}
	var resp nvme.CapsuleResponse
	if ch.Type != 0x5 {
		t.Fatalf("answer %+v, want a CapsuleResp", ch)
	} else if err := cli.ioR.Receive(&resp); err != nil {
		t.Fatal(err)
	}
	return resp.Status, nil
}

// expectNoConnection connects and wants the end of the connection as the only
// answer. Linux tries again after it; a refused Connect could end that.
func expectNoConnection(t *testing.T, addr string) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(20 * time.Second))
	if n, err := conn.Read(make([]byte, 1)); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("read %d bytes, error %v; want the end of the connection", n, err)
	}
}

var notReadyNow = nvme.MakeStatusField(nvme.SCTGeneric, nvme.SCNamespaceNotReady, false)

// A host of a volume that writes through may go on at the next primary. A
// replica that does not serve the volume any more ends its connection; the host
// connects again and sends the command again. A status would become an I/O error
// in the guest. A volume with a write cache answers as before, and so does a
// replica that is only busy for now.
func TestAReplicaThatDoesNotServeAWriteThroughVolumeEndsTheConnection(t *testing.T) {
	for _, tc := range []struct {
		what         string
		err          error
		writeThrough bool
		want         uint16 // the status; 0: the end of the connection
	}{
		{"replaced", frontend.ErrStalePrimary, true, 0},
		{"stopping", frontend.ErrBackendClosed, true, 0},
		{"not ready for now", frontend.ErrNotReady, true, notReadyNow},
		{"replaced, with a write cache", frontend.ErrStalePrimary, false, nvme.MakeStatusField(nvme.SCTPathRelated, nvme.SCPathAsymAccessTransition, true)},
	} {
		for op, opcode := range map[string]uint8{"flush": 0x00, "write": 0x01, "read": 0x02} {
			t.Run(fmt.Sprintf("%s/%s", tc.what, op), func(t *testing.T) {
				b := newRefusingBackend(tc.writeThrough)
				tg, addr := startTargetWith(t, nvme.TargetConfig{Provider: testback.NewStaticProvider(b)})
				defer tg.Close()
				cli := dialAndConnect(t, addr)
				defer cli.close()
				b.refuse(tc.err)
				status, err := refusedIO(t, cli, opcode)
				if tc.want == 0 && !errors.Is(err, io.EOF) || tc.want != 0 && (err != nil || status != tc.want) {
					t.Fatalf("status 0x%04x, error %v; want 0x%04x (0: the end of the connection)", status, err, tc.want)
				}
			})
		}
	}
}

// No write can complete, because too few replicas are there or because they
// follow another primary already. The host is told so for a moment only: it
// would give up. Then its connection ends, and none is taken before a flush
// gets through. A log without room is no reason to send it away.
func TestAWriteThroughVolumeWhoseWritesDoNotCompleteSendsItsHostAway(t *testing.T) {
	for what, refusal := range map[string]error{"replicas": frontend.ErrNotReady, "room": frontend.ErrBackendBusy} {
		t.Run("lack of "+what, func(t *testing.T) {
			t.Parallel()
			b := newRefusingBackend(true)
			tg, addr := startTargetWith(t, nvme.TargetConfig{Provider: testback.NewStaticProvider(b)})
			defer tg.Close()
			cli := dialAndConnect(t, addr)
			defer cli.close()
			b.refuse(refusal)
			start, refusals := time.Now(), 0
			ctx, cancel := waits.Deadline(t, context.Background(), 20*time.Second)
			defer cancel()
			if err := waits.Poll(ctx, "the end of the connection", 100*time.Millisecond, func(context.Context) (bool, error) {
				status, err := refusedIO(t, cli, 0x01)
				if errors.Is(err, io.EOF) && what == "replicas" {
					return true, nil
				}
				if err != nil || status != notReadyNow {
					t.Fatalf("write %d: status 0x%04x, error %v; want 0x%04x", refusals, status, err, notReadyNow)
				}
				refusals++
				return what == "room" && time.Since(start) > 3*time.Second, nil
			}); err != nil {
				t.Fatal(err)
			}
			if took := time.Since(start); refusals == 0 || took < 2*time.Second {
				t.Errorf("the connection ended after %d refusals in %v; want 2 s of them", refusals, took)
			}
			if what == "replicas" {
				expectNoConnection(t, addr)
				b.refuse(nil)
				dialAndConnect(t, addr).close()
			}
		})
	}
}

// momentaryANA is inaccessible at one look, when next is set.
type momentaryANA struct {
	*mutableANAEventProvider
	next atomic.Bool
}

func (p *momentaryANA) ANAState() nvme.ANAState {
	if p.next.CompareAndSwap(true, false) {
		return nvme.ANAInaccessible
	}
	return p.mutableANAEventProvider.ANAState()
}

// A host with native multipath that learns that its path is not usable sends no
// I/O on it, and waits for it while it is connected. So it is not told: the
// connection of an idle host ends too, but not when the path was away for a
// moment. A new epoch of the same primary is only a notice, as before.
func TestAReplacedPrimaryEndsTheConnectionOfAnIdleWriteThroughHost(t *testing.T) {
	ana := &momentaryANA{mutableANAEventProvider: newMutableANAEventProvider(nvme.ANAOptimized, 7)}
	tg, addr := startTargetWith(t, nvme.TargetConfig{
		Provider: testback.NewStaticProvider(writeThroughBackend{newWriteCacheBackend()}),
		Handler:  nvme.HandlerConfig{ANA: ana},
	})
	defer tg.Close()
	cli := dialAndConnect(t, addr)
	defer cli.close()
	aerCID := cli.adminAER(t)
	ana.next.Store(true)
	expectNoANANotice(t, cli, ana.mutableANAEventProvider)
	if ana.next.Load() {
		t.Fatal("setup: the target did not look at the path")
	}
	ana.changeCount.Store(8)
	expectANANotice(t, cli, aerCID)
	cli.adminAER(t)
	start := time.Now()
	ana.state.Store(uint32(nvme.ANAInaccessible))
	for queue, conn := range map[string]net.Conn{"admin": cli.admin, "I/O": cli.io} {
		_ = conn.SetReadDeadline(time.Now().Add(20 * time.Second))
		if n, err := conn.Read(make([]byte, 1)); n != 0 || !errors.Is(err, io.EOF) {
			t.Errorf("%s queue: read %d bytes, error %v; want the end of the connection", queue, n, err)
		}
	}
	if took := time.Since(start); took < 2*time.Second {
		t.Errorf("the connection ended after %v; want 2 s", took)
	}
}

// Such a replica takes no connection either, not even for metadata.
func TestAReplicaThatDoesNotServeAWriteThroughVolumeTakesNoConnection(t *testing.T) {
	probe := &p4ProbeProvider{backend: writeThroughBackend{newWriteCacheBackend()}}
	tg, addr := startTargetWith(t, nvme.TargetConfig{
		Provider:      p4NotReadyProvider{},
		ProbeProvider: probe,
		Handler:       nvme.HandlerConfig{ANA: testANAProvider{state: nvme.ANANonOptimized, groupID: 1, changeCount: 7}},
	})
	defer tg.Close()
	expectNoConnection(t, addr)
	if got := probe.opens.Load(); got != 1 {
		t.Fatalf("setup: the probe backend was asked for %d times, want once", got)
	}
}

// The primary changes while a host connects: its admin queue is at one replica,
// and its data queue comes to the next, which does not know the controller. With
// Do Not Retry the host of a volume that writes through would give it up.
func TestADataQueueOfAWriteThroughHostAtTheNextPrimaryMayTryAgain(t *testing.T) {
	for _, writeThrough := range []bool{true, false} {
		tg, addr := startTargetWith(t, nvme.TargetConfig{Provider: testback.NewStaticProvider(newRefusingBackend(writeThrough))})
		defer tg.Close()
		conn := dialAndHandshake(t, addr)
		defer func() { _ = conn.Close() }()
		buf := make([]byte, 1024)
		data := nvme.ConnectData{CNTLID: 9999, SubNQN: "nqn.2026-04.example.v3:subsys", HostNQN: "nqn.2026-04.example.host:1"}
		data.Marshal(buf)
		if err := nvme.NewWriter(conn).SendWithData(0x4, 0, &nvme.CapsuleCommand{OpCode: 0x7F, FCType: 0x01, CID: 1, D10: 1 << 16}, 64, buf); err != nil {
			t.Fatal(err)
		}
		want := nvme.MakeStatusField(nvme.SCTCommandSpecific, nvme.SCConnectInvalidParameters, !writeThrough)
		if got := recvCapsuleResp(t, nvme.NewReader(conn)).Status; got != want {
			t.Errorf("write-through %v: status 0x%04x, want 0x%04x", writeThrough, got, want)
		}
	}
}
