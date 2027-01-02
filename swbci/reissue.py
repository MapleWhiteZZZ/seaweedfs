P='core/host/master/product_loop.go'
G='if !ok || slot.Incarnation != asked.Incarnation || !authority.PrimaryRestarted(slot, current) ||'
R='return slot, ok && slot.ServerID == vol.Slots[i].ServerID && slot.Reachable && slot.Eligible && !slot.Withdrawn && slot.DataAddr != "" && slot.CtrlAddr != ""'
M=[
 ('an answer of the process before',P,G,G.replace('slot.Incarnation != asked.Incarnation ||','asked.ReplicaID == "x" ||')),
 ('claimed on another server',P,R,R.replace(' slot.ServerID == vol.Slots[i].ServerID &&','')),
 ('a primary that did not restart',P,G,G.replace(' !authority.PrimaryRestarted(slot, current) ||','')),
 ('not reachable',P,R,R.replace(' slot.Reachable &&','')),
 ('not eligible',P,R,R.replace(' slot.Eligible &&','')),
 ('withdrawn',P,R,R.replace(' !slot.Withdrawn &&','')),
 ('without enough peers',P,'!enoughPeers(h.lineAckProfile(), len(candidates), len(h.freshPromotionPeers(vol.VolumeID, candidates)))','len(candidates) == 0'),
 ('peers that do not report count',P,'!enoughPeers(h.lineAckProfile(), len(candidates), len(h.freshPromotionPeers(vol.VolumeID, candidates)))','!enoughPeers(h.lineAckProfile(), len(candidates), len(candidates))'),
 ('held by the profile',P,'				if !resume() {\n					h.log.Printf("blockmaster: promotion gate unsupported volume=%s current=%s %s: no automatic failover"','				if true {\n					h.log.Printf("blockmaster: promotion gate unsupported volume=%s current=%s %s: no automatic failover"'),
 ('in its boot grace',P,'				if !resume() {\n					h.log.Printf("blockmaster: promotion gate unsupported volume=%s current=%s not ready but in boot grace','				if true {\n					h.log.Printf("blockmaster: promotion gate unsupported volume=%s current=%s not ready but in boot grace'),
 ('after a failed fencing round',P,'				if resume() {\n					return out\n				}\n',''),
 ('no replica to take over',P,'		if !enabledCandidate && !resume() {','		if !enabledCandidate {'),
 ('continued before the choice',P,'		enabledCandidate := false\n		for _, slot := range vol.Slots {\n			if slot.ReplicaID != current.ReplicaID && allowed','		if resume() {\n			return out\n		}\n		enabledCandidate := false\n		for _, slot := range vol.Slots {\n			if slot.ReplicaID != current.ReplicaID && allowed'),
 ('one peer less than a quorum',P,'return (fresh+1)/2 >= (peers+1)/2','return (fresh+2)/2 >= (peers+1)/2'),
 ('one peer more than a quorum',P,'return (fresh+1)/2 >= (peers+1)/2','return fresh/2 >= (peers+1)/2'),
 ('one peer less than all',P,'		return fresh >= peers\n','		return fresh >= peers-1\n'),
 ('best effort waits',P,'	case "best_effort":\n		return true','	case "best_effort":\n		return fresh > 0'),
 ('a volume whose placement names no addresses is skipped',P,'		vol.Slots = append(vol.Slots, authority.ReplicaCandidate{\n			ReplicaID: slot.ReplicaID,','		if dataAddr == "" || ctrlAddr == "" {\n			return authority.VolumeTopologySnapshot{}\n		}\n		vol.Slots = append(vol.Slots, authority.ReplicaCandidate{\n			ReplicaID: slot.ReplicaID,'),
 ('the replica that takes over is asked for without its addresses',P,'			if ok && (target.DataAddr == "" || target.CtrlAddr == "") {','			if false {'),
 ('a slot without an address',P,R,R.replace(' && slot.DataAddr != "" && slot.CtrlAddr != ""','')),
 ('a round that published nothing is forgotten',P,'			if !ok {\n				h.noteFencePending(vol.VolumeID, current.Epoch+1)','			if !ok {'),
 ('the target is not checked',P,'target, ok = reported(replicaIndex(vol.Slots, target.ReplicaID))','target, ok = h.freshCurrentSlot(vol.VolumeID, target.ReplicaID)'),
 ('an unknown profile passes',P,'		return true\n	}\n	return false\n}\n\n// logGate','		return true\n	}\n	return true\n}\n\n// logGate'),
]
