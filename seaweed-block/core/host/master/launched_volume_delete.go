package master

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A volume whose replicas the launcher runs is deleted in two steps, because
// blockmaster cannot see whether a replica has stopped, and Kubernetes can.
//
// DeleteVolume records the deletion, which is final. From then on the volume
// gets no assignment and no workload, and no volume can take its name.
//
// The launcher has each of its Deployments remove the replica's directory, and
// deletes it (launcher.RemoveState). The first pass that finds none of them,
// when no replica has reported for a freshness window and a half either, removes
// the records. Until then they hold the volume's ports: the next volume would
// get the same addresses, and a primary that still runs on a node that lost its
// contact would write to that volume's replicas.

// launcherDeleteToken names the reservation of such a delete.
const launcherDeleteToken = "delete-volume"

// launcherKeepsVolumes says that the replicas which the launcher runs keep this
// master's volumes on their nodes. A volume with a layout in the filer has a
// holder instead, and stays until that one has released it.
func (h *Host) launcherKeepsVolumes() bool {
	return h.cfg.LauncherRunsReplicas && !h.cfg.WorkspaceRPC && h.cfg.LayoutCreateVolume == nil
}

// beginVolumeDelete records the deletion and answers what the delete waits for.
// Every retry repeats it: a restart may have come between its two writes.
// Callers hold workspaceMu.
func (h *Host) beginVolumeDelete(ctx context.Context, volume string) error {
	if err := h.VolumeDeleteAuthority(volume, launcherDeleteToken).reserveLocked(ctx); err != nil {
		return workspaceError(err)
	}
	if err := h.Publisher().RetireDeletedWorkspace(ctx, volume); err != nil {
		return workspaceError(err)
	}
	waits := "its replicas have not all stopped and removed their data yet"
	if left := h.replicasLeft(volume, h.obs.Store().Snapshot()); len(left) > 0 {
		waits += ": " + strings.Join(left, ", ")
	}
	return status.Error(codes.FailedPrecondition, waits)
}

// replicasLeft names the replicas of a deleted volume that may still run, and
// why: the last launcher pass found a Deployment of them, or they have reported
// within the freshness window. A pod that was removed by force has no Deployment,
// and its process may still run. Callers hold workspaceMu.
func (h *Host) replicasLeft(volume string, receipts primaryReceipts) (left []string) {
	placement, _ := h.Lifecycle().Placements.GetPlacement(volume)
	deployed := slices.Clone(h.deletesLeft[volume])
	for _, slot := range placement.Slots {
		isIt := func(replica string) bool { return replica == slot.ReplicaID }
		silent := receipts.EvaluatedAt().Sub(receipts.SlotSilentSince(slot.ServerID, volume, slot.ReplicaID))
		if slices.ContainsFunc(deployed, isIt) {
			left = append(left, fmt.Sprintf("%s on %s (it has a Deployment)", slot.ReplicaID, slot.ServerID))
		} else if window := h.cfg.Freshness.EffectiveFreshnessWindow(); silent < window {
			left = append(left, fmt.Sprintf("%s on %s (silent for %v, not yet %v)", slot.ReplicaID, slot.ServerID, silent.Round(time.Second), window))
		}
		deployed = slices.DeleteFunc(deployed, isIt)
	}
	for _, replica := range deployed { // the placement no longer has it
		left = append(left, replica+" (it has a Deployment)")
	}
	return left
}

// SettleVolumeDeletes takes what one launcher pass saw: the volumes that its
// plan left out as deleted, and the replicas of each that Kubernetes still has a
// Deployment of. The records of a volume without any replica left are removed.
func (h *Host) SettleVolumeDeletes(ctx context.Context, deleted []string, deployed map[string][]string) error {
	h.workspaceMu.Lock()
	defer h.workspaceMu.Unlock()
	if !h.launcherKeepsVolumes() {
		return nil // its holder releases it
	}
	receipts, window := h.obs.Store().Snapshot(), h.cfg.Freshness.EffectiveFreshnessWindow()
	now := receipts.EvaluatedAt()
	step := min(now.Sub(h.deletesAt), time.Second)
	quiet := make(map[string]time.Duration, len(deleted))
	h.deletesLeft, h.deletesAt = deployed, now
	var errs []error
	for _, volume := range deleted {
		if len(h.replicasLeft(volume, receipts)) > 0 {
			continue
		}
		// A replica is silent as well when this master was paused, but reports
		// soon after. So it takes half a window more, in which the time between
		// two passes counts as a second at most: a pause does not count, and
		// passes that the Kubernetes API makes slow still get there.
		if quiet[volume] = h.deletesQuiet[volume] + step; quiet[volume] < window/2 {
			continue
		}
		// Again, for a master that stopped after it had recorded the deletion.
		err := h.Publisher().RetireDeletedWorkspace(ctx, volume)
		if err == nil {
			err = h.removeVolumeRecords(volume)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("remove the records of the deleted volume %s: %w", volume, err))
			continue
		}
		log.Printf("blockmaster: volume=%s deleted: its replicas have stopped, and its records are removed", volume)
	}
	h.deletesQuiet = quiet
	return errors.Join(errs...)
}

// removeVolumeRecords removes the volume's own record last: as long as that is
// there, the delete goes on after a failure or a restart.
func (h *Host) removeVolumeRecords(volume string) error {
	stores := h.Lifecycle()
	if err := stores.Placements.DeletePlacement(volume); err != nil {
		return err
	}
	if err := stores.WorkspaceBindings.DeleteVolume(volume); err != nil {
		return err
	}
	return stores.Volumes.DeleteVolume(volume)
}
