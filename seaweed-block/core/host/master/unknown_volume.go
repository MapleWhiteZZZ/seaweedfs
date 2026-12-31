package master

// LeaveUnknownVolume reports whether the replicas and the address of a volume
// have to stay as they are: this blockmaster has no record of the volume, and
// none of its deletion. They are no leftover then. Blockmaster was started on an
// empty lifecycle store, or on an older copy of it, and the volume may be in use.
func (h *Host) LeaveUnknownVolume(volumeID string) bool {
	if stores := h.Lifecycle(); stores != nil {
		_, recorded := stores.Volumes.GetVolume(volumeID)
		if recorded || stores.Volumes.Deleted(volumeID) || stores.Deletions.Reserved(volumeID) {
			return false
		}
	}
	if _, logged := h.unknownVolumes.LoadOrStore(volumeID, true); !logged {
		h.log.Printf("blockmaster: volume=%q has replicas in Kubernetes and no record here: they stay as they are (logged once). If blockmaster was started on an empty or older --lifecycle-store, start it on the directory that has the volume. If the volume is gone for good, delete its Deployments and its Service", volumeID)
	}
	return true
}
