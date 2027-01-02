package iscsi_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/iscsi"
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

var commandsToRefuse = map[string][16]byte{"read": readCDB10(0, 1), "write": writeCDB10(0, 1), "sync": syncCache10CDB(), "path state": reportTPGCDB(16)}

// answerTo sends the command op. It returns its status, or the error of the
// connection.
func answerTo(t *testing.T, cli *testClient, op string) (uint8, error) {
	t.Helper()
	_ = cli.conn.SetDeadline(time.Now().Add(5 * time.Second))
	req := &iscsi.PDU{}
	req.SetOpcode(iscsi.OpSCSICmd)
	req.SetOpSpecific1(iscsi.FlagF)
	switch op {
	case "read", "path state":
		req.BHS[1] |= iscsi.FlagR
		req.SetExpectedDataTransferLength(512)
	case "write":
		req.BHS[1] |= iscsi.FlagW
		req.SetExpectedDataTransferLength(512)
		req.DataSegment = make([]byte, 512)
	}
	req.SetInitiatorTaskTag(7)
	req.SetCmdSN(cli.cmdSN)
	cli.cmdSN++
	req.SetExpStatSN(cli.statSN + 1)
	req.SetCDB(commandsToRefuse[op])
	if err := iscsi.WritePDU(cli.conn, req); err != nil {
		t.Fatal(err)
	}
	resp, err := iscsi.ReadPDU(cli.conn)
	if err != nil {
		return 0, err
	}
	cli.statSN = resp.StatSN()
	return resp.SCSIStatusByte(), nil
}

// expectNoSession asks for a login and wants the end of the connection as the
// only answer: the initiator tries again after it.
func expectNoSession(t *testing.T, addr string) {
	t.Helper()
	cli := dialAndRequestLogin(t, addr, loginOptions{})
	defer func() { _ = cli.conn.Close() }()
	if resp, err := iscsi.ReadPDU(cli.conn); !errors.Is(err, io.EOF) {
		t.Fatalf("answer %v, error %v; want the end of the connection", resp, err)
	}
}

// An initiator of a volume that writes through may go on at the next primary.
// A replica that does not serve the volume any more ends its connection; the
// initiator connects again and sends the command again. A sense code would
// reach the guest as an I/O error. So would the state of a path that is not
// active: the initiator fails the guest's commands by itself from then on. A
// volume with a write cache answers as before, and so does a replica that is
// only busy for now.
func TestAReplicaThatDoesNotServeAWriteThroughVolumeEndsTheConnection(t *testing.T) {
	for _, tc := range []struct {
		what         string
		err          error
		alua         iscsi.ALUAState
		writeThrough bool
		want         uint8 // the status; 0: the end of the connection
	}{
		{"replaced", frontend.ErrStalePrimary, iscsi.ALUAActiveOptimized, true, 0},
		{"stopping", frontend.ErrBackendClosed, iscsi.ALUAActiveOptimized, true, 0},
		{"standby", nil, iscsi.ALUAStandby, true, 0},
		{"assigned again", nil, iscsi.ALUATransitioning, true, 0},
		{"not ready for now", frontend.ErrNotReady, iscsi.ALUAActiveOptimized, true, iscsi.StatusBusy},
		{"replaced, with a write cache", frontend.ErrStalePrimary, iscsi.ALUAActiveOptimized, false, iscsi.StatusCheckCondition},
	} {
		for op := range commandsToRefuse {
			active := tc.alua == iscsi.ALUAActiveOptimized
			if op == "path state" && active {
				continue // it is answered: active
			}
			t.Run(fmt.Sprintf("%s/%s", tc.what, op), func(t *testing.T) {
				b := newRefusingBackend(tc.writeThrough)
				tg, addr := startTarget(t, iscsi.TargetConfig{
					Provider: testback.NewStaticProvider(b),
					Handler:  iscsi.HandlerConfig{ALUA: aluaTestProvider(tc.alua)},
				})
				defer tg.Close()
				cli := dialAndLogin(t, addr)
				defer func() { _ = cli.conn.Close() }()
				b.refuse(tc.err)
				if status, _ := cli.scsiCmd(t, [16]byte{iscsi.ScsiTestUnitReady}, nil, 0); status != iscsi.StatusGood {
					t.Fatalf("TEST UNIT READY: status 0x%02x", status)
				}
				status, err := answerTo(t, cli, op)
				if tc.want == 0 && !errors.Is(err, io.EOF) || tc.want != 0 && (err != nil || status != tc.want) {
					t.Fatalf("status 0x%02x, error %v; want 0x%02x (0: the end of the connection)", status, err, tc.want)
				}
			})
		}
	}
}

// Such a replica takes no session either: the login gets no answer.
func TestAReplicaThatDoesNotServeAWriteThroughVolumeTakesNoSession(t *testing.T) {
	probe := &p6ProbeProvider{backend: writeThroughBackend{testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"})}}
	tg, addr := startTarget(t, iscsi.TargetConfig{
		Provider:      immediateNotReadyProvider{},
		ProbeProvider: probe,
		Handler:       iscsi.HandlerConfig{ALUA: aluaTestProvider(iscsi.ALUAStandby)},
	})
	defer tg.Close()
	expectNoSession(t, addr)
	if got := probe.opens.Load(); got != 1 {
		t.Fatalf("setup: the probe backend was asked for %d times, want once", got)
	}
}

// No write can complete, because too few replicas are there or because they
// follow another primary already. The initiator is told so for a moment only.
// Then its connection ends, and none is taken before a flush gets through. A
// log without room is no reason to send it away.
func TestAWriteThroughVolumeWhoseWritesDoNotCompleteSendsItsInitiatorAway(t *testing.T) {
	for what, refusal := range map[string]error{"replicas": frontend.ErrNotReady, "room": frontend.ErrBackendBusy} {
		t.Run("lack of "+what, func(t *testing.T) {
			t.Parallel()
			b := newRefusingBackend(true)
			tg, addr := startTarget(t, iscsi.TargetConfig{Provider: testback.NewStaticProvider(b)})
			defer tg.Close()
			cli := dialAndLogin(t, addr)
			defer func() { _ = cli.conn.Close() }()
			b.refuse(refusal)
			start, refusals := time.Now(), 0
			ctx, cancel := waits.Deadline(t, context.Background(), 20*time.Second)
			defer cancel()
			if err := waits.Poll(ctx, "the end of the connection", 100*time.Millisecond, func(context.Context) (bool, error) {
				status, err := answerTo(t, cli, []string{"write", "sync"}[refusals%2])
				if errors.Is(err, io.EOF) && what == "replicas" {
					return true, nil
				}
				if err != nil || status != iscsi.StatusBusy {
					t.Fatalf("command %d: status 0x%02x, error %v; want 0x%02x", refusals, status, err, iscsi.StatusBusy)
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
				expectNoSession(t, addr)
				b.refuse(nil)
				_ = dialAndLogin(t, addr).conn.Close()
			}
		})
	}
}
