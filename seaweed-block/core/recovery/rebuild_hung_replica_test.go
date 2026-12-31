package recovery

import (
	"errors"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A replica hangs in its rebuild, or its host is gone: the connection stays open,
// and nothing is taken from it any more. The primary ends the rebuild by itself, and
// its log is not kept for that replica any longer. One that is only slow is rebuilt.
func TestARebuildEndsWhenItsReplicaHangs(t *testing.T) {
	const blocks, all = 16, 1 + 16 + 2 // the frames: the start, the blocks, their end, the barrier
	for _, c := range []struct {
		name  string
		takes int           // the frames that the replica takes
		each  time.Duration // how long it needs for one
		phase Phase         // where the rebuild fails; empty: the replica answers after 29 s
		ends  time.Duration
	}{
		{"at once", 0, 0, PhaseSendStart, 10 * time.Second},
		{"at half of the blocks", 1 + blocks/2, 0, PhaseBaseLane, 10 * time.Second},
		{"before its answer", all, 0, PhaseBarrierResp, 30 * time.Second},
		{"never, it is slow", all, 9 * time.Second, "", (all*9 + 29) * time.Second},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				primary, replica := net.Pipe()
				defer replica.Close()
				go func() {
					for range c.takes {
						time.Sleep(c.each)
						_, _, _ = readFrame(replica)
					}
					if c.phase == "" {
						time.Sleep(29 * time.Second)
						_ = writeFrame(replica, frameBarrierResp, encodeBarrierResp(0))
					}
				}()
				coord, ended := NewPeerShipCoordinator(), make(chan error, 1)
				bridge := NewPrimaryBridge(storage.NewBlockStore(blocks, 4096), coord, nil, func(_ ReplicaID, _, _ uint64, err error) { ended <- err })
				defer bridge.StopAndWait()
				began := time.Now()
				if err := bridge.StartRebuildSession(t.Context(), primary, "r1", 7, 0, 0); err != nil {
					t.Fatal(err)
				}
				if _, kept := coord.MinPinAcrossActiveSessions(); !kept {
					t.Fatal("setup: no log is kept for the rebuild")
				}
				var failed *Failure
				if err := <-ended; c.phase == "" && err != nil {
					t.Errorf("the rebuild of a slow replica fails: %v", err)
				} else if c.phase != "" && (!errors.As(err, &failed) || failed.Kind != FailureWire || failed.Phase != c.phase) {
					t.Errorf("the rebuild ends with %v; want a failed connection in %s", err, c.phase)
				}
				if took := time.Since(began); took != c.ends {
					t.Errorf("it ends after %v; want %v", took, c.ends)
				}
				bridge.StopAndWait()
				if _, kept := coord.MinPinAcrossActiveSessions(); kept {
					t.Error("the log is still kept for it")
				}
			})
		})
	}
}
