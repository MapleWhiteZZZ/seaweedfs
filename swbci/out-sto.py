CP='core/storage/walstore_map_checkpoint_v3.go'; WS='core/storage/walstore.go'; BI='core/storage/base_install_v3.go'; DE='core/storage/descriptor_v3.go'
M=[
 ('the log stays whole in an install', CP, '\ttail := v.w.reclaimThroughV3(releaseLSN)\n', '\ttail := v.w.reclaimThroughV3(releaseLSN)\n\tif c := v.pub.current(); c.BaseState == BaseInstalling {\n\t\ttail = min(tail, c.BaseCursor)\n\t}\n'),
 ('a full log is not synced in an install', WS, '\tif syncLog != nil {', '\tif false && syncLog != nil {'),
 ('a full log fails the append at once', WS, 'for errors.Is(err, errWALFull) {', 'for false {'),
 ('an install whose log moved on is resumed', BI, 'if d.CheckpointLSN > d.BaseLSN {', 'if false && d.CheckpointLSN > d.BaseLSN {'),
 ('an install begins with the old log', BI, 'n.RetainedTail, n.RetainedHead = P, max(n.RetainedHead, P)', 'n.RetainedHead = max(n.RetainedHead, P)'),
 ('an install begins with the old dirty blocks', BI, '\ts.dm.clear()\n\tv.liveInstallID', '\tv.liveInstallID'),
 ('each block of a BASE makes a prepared map stale', BI, 'if p := s.v3.mapProof; s.markMapUnknownV3(uint64(lba)) && p != nil {', 'if p := s.v3.mapProof; (s.markMapUnknownV3(uint64(lba)) || true) && p != nil {'),
 ('no block of a BASE makes a prepared map stale', BI, 'if p := s.v3.mapProof; s.markMapUnknownV3(uint64(lba)) && p != nil {', 'if p := s.v3.mapProof; s.markMapUnknownV3(uint64(lba)) && p != nil && false {'),
]
