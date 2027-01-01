package replication

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// An acknowledgement is counted over the replicas of the volume, not over those
// that the primary has as peers: one that the master has not heard from yet is no
// peer, and a majority of the others may be no majority of the volume.
func TestAReplicaThatIsNoPeerYetCountsAsOneThatHasNotAcknowledged(t *testing.T) {
	for _, c := range []struct {
		mode            DurabilityMode
		replicas, peers int // replicas as the assignment says; 0: an older blockmaster
		want            error
	}{
		{DurabilitySyncQuorum, 3, 0, ErrDurabilityQuorumLost},
		{DurabilitySyncQuorum, 2, 0, ErrDurabilityQuorumLost},
		{DurabilitySyncQuorum, 5, 1, ErrDurabilityQuorumLost},
		{DurabilitySyncQuorum, 3, 1, nil},
		{DurabilitySyncQuorum, 3, 2, nil},
		{DurabilitySyncQuorum, 1, 0, nil},
		{DurabilitySyncQuorum, 0, 0, nil},
		{DurabilitySyncAll, 3, 0, ErrDurabilityBarrierFailed},
		{DurabilitySyncAll, 3, 1, ErrDurabilityBarrierFailed},
		{DurabilitySyncAll, 3, 2, nil},
		{DurabilitySyncAll, 1, 0, nil},
		{DurabilitySyncAll, 0, 1, nil},
		{DurabilityBestEffort, 3, 0, nil},
		{DurabilityBestEffort, 3, 1, nil},
	} {
		t.Run(fmt.Sprintf("%s, %d of %d", c.mode, c.peers, c.replicas), func(t *testing.T) {
			var targets []ReplicaTarget
			for i := range c.peers {
				id := fmt.Sprintf("r%d", i+2)
				addr, _ := replicaHarness(t, id)
				targets = append(targets, targetFor(id, addr, 1, 1))
			}
			v := volumeHarness(t, "vol1") // after the replicas: it is closed before them
			v.SetDurabilityMode(c.mode)
			v.SetReplicaCount(c.replicas)
			if err := v.UpdateReplicaSet(1, targets); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := waits.Deadline(t, context.Background(), 10*time.Second)
			defer cancel()
			data := make([]byte, 4096)
			lsn, err := v.store.Write(0, data)
			if err != nil {
				t.Fatal(err)
			}
			if err := v.OnLocalWrite(ctx, LocalWrite{LBA: 0, LSN: lsn, Data: data}); !errors.Is(err, c.want) {
				t.Errorf("the write: %v; want %v", err, c.want)
			}
			if err := v.Sync(ctx, lsn); !errors.Is(err, c.want) {
				t.Errorf("the flush: %v; want %v", err, c.want)
			}
		})
	}
}
