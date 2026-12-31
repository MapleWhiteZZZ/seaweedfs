package replication

import (
	"sort"
	"sync"
	"time"
)

// VolumeHealth is what the primary of a volume knows of the volume's replicas.
type VolumeHealth struct {
	Replicas int          // how many the volume has, the primary's own included
	Required int          // how many of them must have a write before it is acknowledged
	InSync   int          // how many of them count for that now
	Peers    []PeerHealth // all but the primary's own, by id
}

// PeerHealth is what the primary knows of one other replica.
type PeerHealth struct {
	ReplicaID string
	State     ReplicaState
	InSync    bool   // it counts toward the acknowledgement of a write
	Answered  bool   // it has told the primary what it has; before that, Behind says nothing
	Behind    uint64 // entries that a flush has covered and that it has not said are on its disk

	RebuildSent, RebuildSize uint64 // bytes: of its rebuild so far, and in all; 0 of 0 when none runs
}

// Health is false when the volume cannot say within some milliseconds. Its lock
// is held while a change of the replicas asks each of them for its end, for
// seconds when one does not answer.
func (v *ReplicationVolume) Health() (h VolumeHealth, ok bool) {
	if !lockSoon(&v.mu) {
		return VolumeHealth{}, false
	}
	mode, flushed := v.durabilityMode, v.flushed
	peers := make([]*ReplicaPeer, 0, len(v.peers))
	for _, peer := range v.peers {
		peers = append(peers, peer)
	}
	v.mu.Unlock()

	h = VolumeHealth{Replicas: len(peers) + 1, Required: 1, InSync: 1}
	switch mode {
	case DurabilitySyncQuorum:
		h.Required = h.Replicas/2 + 1
	case DurabilitySyncAll:
		h.Required = h.Replicas
	}
	for _, peer := range peers {
		p := peer.health(flushed)
		if p.InSync {
			h.InSync++
		}
		h.Peers = append(h.Peers, p)
	}
	sort.Slice(h.Peers, func(i, j int) bool { return h.Peers[i].ReplicaID < h.Peers[j].ReplicaID })
	return h, true
}

// health is unknown while the peer's lock is held through a send, when its live
// session is renewed after a recovery.
func (p *ReplicaPeer) health(flushed uint64) PeerHealth {
	h := PeerHealth{ReplicaID: p.target.ReplicaID}
	h.RebuildSent, h.RebuildSize = p.executor.RebuildProgress(h.ReplicaID)
	if !lockSoon(&p.mu) {
		return h
	}
	defer p.mu.Unlock()
	h.State, h.InSync, h.Answered = p.state, p.countsLocked(), p.answered
	if h.Answered && flushed > p.end {
		h.Behind = flushed - p.end
	}
	return h
}

// lockSoon locks mu, or gives up after 20 tries: for a question that must not
// wait for a disk or for another host.
func lockSoon(mu *sync.Mutex) bool {
	for tries := 1; !mu.TryLock(); tries++ {
		if tries == 20 {
			return false
		}
		time.Sleep(time.Millisecond)
	}
	return true
}
