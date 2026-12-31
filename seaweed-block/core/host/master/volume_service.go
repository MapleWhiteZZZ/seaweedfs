package master

import (
	"slices"
	"sync"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
)

// A volume with an address of its own keeps a mounted host through a
// failover: the address leads to whichever replica is the primary, and the
// host connects to it again. It needs a primary that reports a write-through
// frontend. On any other volume a host that goes on with the next primary can
// lose writes that completed after its last flush, and does not notice.
//
// blockmaster keeps the addresses (cmd/blockmaster, volume_service.go). This
// file has what it works from, and the address for the status answer.

// PrimaryFrontend is where the primary of a write-through volume serves
// hosts now.
type PrimaryFrontend struct {
	VolumeID  string
	ReplicaID string
	Protocol  string // "nvme" or "iscsi"
	Addr      string // host:port
}

// WriteThroughPrimaries lists the volumes of the lifecycle store whose
// primary reports a write-through frontend. A volume whose primary has no
// fresh report is not in it: its address stays where it is.
func (h *Host) WriteThroughPrimaries() []PrimaryFrontend {
	if h.lifecycle == nil {
		return nil
	}
	var out []PrimaryFrontend
	for _, v := range h.lifecycle.Volumes.ListVolumes() {
		line, ok := h.boot.Publisher.VolumeAuthorityLine(v.Spec.VolumeID)
		if !ok || !line.Assigned {
			continue
		}
		_, slot, ok := h.holderSlotFact(v.Spec.VolumeID, line.ReplicaID, line.Epoch)
		if !ok {
			continue
		}
		for _, f := range slot.Frontends {
			if f.WriteThrough && f.Addr != "" {
				out = append(out, PrimaryFrontend{VolumeID: v.Spec.VolumeID, ReplicaID: line.ReplicaID, Protocol: f.Protocol, Addr: f.Addr})
				break
			}
		}
	}
	return out
}

// HasVolume reports whether the lifecycle store has the volume, and it is not
// being deleted.
func (h *Host) HasVolume(volumeID string) bool {
	if h.lifecycle == nil {
		return false
	}
	_, ok := h.lifecycle.Volumes.GetVolume(volumeID)
	return ok && !h.lifecycle.Deletions.Reserved(volumeID)
}

// volumeServiceAddrs is the address that each volume was given, in memory
// only: after a start blockmaster asks for every one again.
type volumeServiceAddrs struct {
	mu     sync.Mutex
	byName map[string]string
}

// SetVolumeServiceAddr records the address that leads to the primary of the
// volume; "" forgets it.
func (h *Host) SetVolumeServiceAddr(volumeID, addr string) {
	s := &h.serviceAddrs
	s.mu.Lock()
	defer s.mu.Unlock()
	if addr == "" {
		delete(s.byName, volumeID)
		return
	}
	if s.byName == nil {
		s.byName = map[string]string{}
	}
	s.byName[volumeID] = addr
}

// volumeService is the status answer's service: nil for a volume that has no
// address of its own.
func (h *Host) volumeService(volumeID, primary string, frontends []*control.FrontendTarget) *control.VolumeService {
	if !h.cfg.VolumeServices || !slices.ContainsFunc(frontends, func(f *control.FrontendTarget) bool { return f.ReplicaId == primary && f.WriteThrough }) {
		return nil
	}
	h.serviceAddrs.mu.Lock()
	defer h.serviceAddrs.mu.Unlock()
	return &control.VolumeService{Addr: h.serviceAddrs.byName[volumeID]}
}
