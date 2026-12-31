package master

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/geometry"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/lifecycleclient"
)

// A volume gets larger in two steps, so that no host is shown a block that a
// replica cannot store:
//
//  1. The size is recorded as the one to grow to, and goes to the replicas with
//     the assignment. Each makes its own store that large and reports it.
//  2. When every replica that reports has it, and they are a majority with the
//     primary among them, it is recorded as the volume's size. With the next
//     assignment they show it to hosts, and the call is answered.
//
// Only an ExpandVolume call takes these steps. When one ends early, the next
// goes on from where the replicas are. In between their stores are larger than
// the volume, which no host sees.

const (
	// expandWait bounds one ExpandVolume call: a store grows within seconds,
	// and a replica that needs longer goes on without the call.
	expandWait = 20 * time.Second
	// expandPoll is how often a call looks at what the replicas report.
	expandPoll = 200 * time.Millisecond
	// expandMargin: a call answers this long before its caller stops waiting.
	expandMargin = 500 * time.Millisecond
)

// unhealthySmallStore is the unhealthy reason of a replica whose store is
// smaller than its volume.
const unhealthySmallStore = "store_smaller_than_volume"

func (s *services) ExpandVolume(ctx context.Context, req *control.ExpandVolumeRequest) (*control.ExpandVolumeResponse, error) {
	id, size := req.GetVolumeId(), req.GetSizeBytes()
	if id == "" || size == 0 || size%4096 != 0 {
		return nil, status.Error(codes.InvalidArgument, "expand volume: volume_id and size_bytes, in whole blocks of 4096 bytes, are required")
	}
	h := s.host
	if h.lifecycle == nil {
		return nil, lifecycleclient.WithReason(status.New(codes.FailedPrecondition, "lifecycle store is not configured"), lifecycleclient.ReasonLifecycleStoreNotConfigured).Err()
	}
	if err := h.askToGrow(id, size); err != nil {
		return nil, err
	}
	end := time.Now().Add(expandWait)
	if d, ok := ctx.Deadline(); ok && d.Add(-expandMargin).Before(end) {
		end = d.Add(-expandMargin)
	}
	tick := time.NewTicker(expandPoll)
	defer tick.Stop()
	for {
		rec, missing, err := h.finishGrowth(id, size)
		if err != nil {
			return nil, err
		}
		if missing == nil {
			return &control.ExpandVolumeResponse{SizeBytes: rec.SizeBytes()}, nil
		}
		if time.Now().After(end) {
			return nil, status.Errorf(missing.code, "expand volume: %s to %d bytes: %s", id, size, missing.what)
		}
		select {
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		case <-tick.C:
		}
	}
}

// askToGrow records size as the one that every store of the volume shall have,
// unless the volume has it. It changes nothing when a replica cannot take part.
func (h *Host) askToGrow(volumeID string, size uint64) error {
	h.workspaceMu.Lock()
	defer h.workspaceMu.Unlock()
	rec, ok := h.lifecycle.Volumes.GetVolume(volumeID)
	if !ok || h.lifecycle.Deletions.Reserved(volumeID) {
		return status.Errorf(codes.NotFound, "expand volume: %s not found", volumeID)
	}
	if size <= rec.SizeBytes() {
		return nil
	}
	if rec.StoreReady {
		return status.Errorf(codes.FailedPrecondition, "expand volume: %s has a chunk layer; such a volume keeps the size of its creation", volumeID)
	}
	if err := geometry.ValidateNewVolumeSizeAtLevel(size, h.formatLevel()); errors.Is(err, geometry.ErrSizeRequiresFormatLevel1) {
		return lifecycleclient.WithReason(status.Newf(codes.FailedPrecondition, "expand volume: %v", err), lifecycleclient.ReasonSizeRequiresFormatLevel1).Err()
	} else if err != nil {
		return status.Errorf(codes.OutOfRange, "expand volume: %v", err)
	}
	primary, stores := h.replicaStores(volumeID)
	if _, ok := stores[primary]; !ok {
		return status.Errorf(codes.Unavailable, "expand volume: %s has no primary that reports to this master", volumeID)
	}
	for id, f := range stores {
		if f.StoreBytes == 0 || f.ServedBytes == 0 {
			return status.Errorf(codes.FailedPrecondition, "expand volume: replica %s of %s does not report the size of its store: it is starting, or it cannot make the volume larger while it is served (an older release, a chunk layer, a ublk or NVMe/RDMA frontend)", id, volumeID)
		}
	}
	shown := rec.SizeBytes()
	if rec.GrowToBytes == 0 { // it may have been started with more than it was created with
		shown = max(shown, stores[primary].ServedBytes)
	}
	if _, err := h.lifecycle.Volumes.GrowVolume(volumeID, size, shown); err != nil {
		return lifecycleError("expand volume", err)
	}
	h.log.Printf("blockmaster: ExpandVolume volume=%q: every store is to have %d bytes; hosts see %d", volumeID, size, shown)
	h.attest.resend(volumeID)
	return nil
}

// growthMissing is what an expansion waits for, and the code of an answer that
// says so: FailedPrecondition when a replica said that it cannot.
type growthMissing struct {
	what string
	code codes.Code
}

// finishGrowth records size as the volume's own once the stores have it, and
// tells what is missing until its hosts see it: nil when they do.
func (h *Host) finishGrowth(volumeID string, size uint64) (lifecycle.VolumeRecord, *growthMissing, error) {
	h.workspaceMu.Lock()
	defer h.workspaceMu.Unlock()
	rec, ok := h.lifecycle.Volumes.GetVolume(volumeID)
	if !ok {
		return rec, nil, status.Errorf(codes.NotFound, "expand volume: %s not found", volumeID)
	}
	if size <= rec.Spec.SizeBytes {
		return rec, nil, nil // it was created with as much
	}
	primary, stores := h.replicaStores(volumeID)
	if size > rec.SizeBytes() {
		if rec.GrowToBytes != size {
			return rec, nil, status.Errorf(codes.Aborted, "expand volume: %s is to have %d bytes since: another call asked for it", volumeID, rec.GrowToBytes)
		}
		if missing := storesMissing(size, primary, stores, rec.Spec.ReplicationFactor); missing != nil {
			return rec, missing, nil
		}
		var err error
		if rec, err = h.lifecycle.Volumes.VolumeGrown(volumeID, size); err != nil {
			return rec, nil, lifecycleError("expand volume", err)
		}
		h.log.Printf("blockmaster: ExpandVolume volume=%q has %d bytes", volumeID, size)
		h.attest.resend(volumeID)
	}
	if stores[primary].ServedBytes < size {
		return rec, &growthMissing{"its primary does not show it to hosts yet", codes.Unavailable}, nil
	}
	for id, f := range stores { // a host may have a path to each; 0: not known, it shows none a size
		if f.ServedBytes != 0 && f.ServedBytes < size {
			return rec, &growthMissing{"replica " + id + " does not show it to hosts yet", codes.Unavailable}, nil
		}
	}
	return rec, nil, nil
}

// storesMissing tells why a volume cannot have size yet: nil when every replica
// that reports has a store of it, the primary among them, and they are a
// majority. One that is away is not waited for; it grows when it is back, and
// is no primary until then (refuseSmallStores).
func storesMissing(size uint64, primary string, stores map[string]authority.SlotFact, rf int) *growthMissing {
	if _, ok := stores[primary]; !ok {
		return &growthMissing{"it has no primary that reports to this master", codes.Unavailable}
	}
	var small []string
	code := codes.Unavailable
	for id, f := range stores {
		if f.StoreBytes >= size {
			continue
		}
		s := fmt.Sprintf("replica %s has %d", id, f.StoreBytes)
		if f.GrowRefused != "" {
			s, code = s+" ("+f.GrowRefused+")", codes.FailedPrecondition
		}
		small = append(small, s)
	}
	sort.Strings(small)
	switch need := rf/2 + 1; {
	case len(small) != 0:
		return &growthMissing{strings.Join(small, ", "), code}
	case len(stores) < need:
		return &growthMissing{fmt.Sprintf("%d of its %d replicas report, %d are needed", len(stores), rf, need), codes.Unavailable}
	}
	return nil
}

// replicaStores is the last fresh report of each replica of the volume, by its
// id, and the id of the primary: "" without one. The primary's is the report of
// the server that its line names.
func (h *Host) replicaStores(volumeID string) (primary string, stores map[string]authority.SlotFact) {
	line, ok := h.Publisher().VolumeAuthorityLine(volumeID)
	if ok && line.Assigned {
		primary = line.ReplicaID
	}
	stores = map[string]authority.SlotFact{}
	for _, id := range h.replicaSlotsFor(volumeID) {
		var fact authority.SlotFact
		if id == primary {
			_, fact, ok = h.holderSlotFact(volumeID, id, line.Epoch)
		} else {
			fact, ok = h.obs.Store().SlotFact(volumeID, id)
		}
		if ok {
			stores[id] = fact
		}
	}
	return primary, stores
}

// resend makes volumeID's subscribers get its current assignment again.
func (s *storeAttestations) resend(volumeID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.notifyLocked(volumeID)
}

// refuseSmallStores marks the slots whose store is smaller than their volume:
// the replica was away when the volume grew. It cannot be the primary until it
// has grown too, or its hosts would see their disk shrink. A size that is not
// reported is not judged.
func (h *Host) refuseSmallStores(slots []authority.HeartbeatSlot) {
	if h.lifecycle == nil {
		return
	}
	for i := range slots {
		s := &slots[i]
		rec, ok := h.lifecycle.Volumes.GetVolumeSnapshot(s.VolumeID)
		if !ok || rec.GrownBytes == 0 || s.StoreBytes == 0 || s.StoreBytes >= rec.GrownBytes {
			continue
		}
		s.Eligible = false
		if s.UnhealthyReason == "" {
			s.UnhealthyReason = unhealthySmallStore
		}
	}
}
