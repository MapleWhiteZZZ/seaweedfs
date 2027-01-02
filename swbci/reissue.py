P='core/host/master/product_loop.go'
G="if !fresh || !slot.Reachable || !slot.Eligible || slot.Withdrawn || slot.ServerID != vol.Slots[currentIdx].ServerID ||\n				slot.Incarnation != asked.Incarnation || !authority.PrimaryRestarted(slot, current) ||"
M=[
 ('an answer of the process before',P,G,G.replace('slot.Incarnation != asked.Incarnation ||','asked.ReplicaID == "x" ||')),
 ('claimed on another server',P,G,G.replace(' slot.ServerID != vol.Slots[currentIdx].ServerID ||','')),
 ('a primary that did not restart',P,G,G.replace(' !authority.PrimaryRestarted(slot, current) ||','')),
 ('not reachable',P,G,G.replace(' !slot.Reachable ||','')),
 ('not eligible',P,G,G.replace(' !slot.Eligible ||','')),
 ('withdrawn',P,G,G.replace(' slot.Withdrawn ||','')),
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
 ('best effort waits',P,'		return fresh >= peers\n	}\n	return true','		return fresh >= peers\n	}\n	return fresh > 0'),
 ('a volume whose placement names no addresses is skipped',P,'		vol.Slots = append(vol.Slots, authority.ReplicaCandidate{\n			ReplicaID: slot.ReplicaID,','		if dataAddr == "" || ctrlAddr == "" {\n			return authority.VolumeTopologySnapshot{}\n		}\n		vol.Slots = append(vol.Slots, authority.ReplicaCandidate{\n			ReplicaID: slot.ReplicaID,'),
 ('the replica that takes over is asked for without its addresses',P,'			if ok && (target.DataAddr == "" || target.CtrlAddr == "") {','			if false {'),
]
