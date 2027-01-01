G, S, D, U, C, W, P = ['core/storage/' + f for f in ('grow_v3.go', 'superblock_v3.go', 'descriptor_v3.go', 'chunk_map_publication_v3.go', 'chunk_lsn_map_v3.go', 'walstore.go', 'data_sync.go')]
R = 'core/storage/walstore_readonly_v3.go'
M = [
 ('one slot only', G, '	if _, err := v.pub.publish(nil, nil, nil); err != nil {\n		return err\n	}\n', ''),
 ('new blocks in range after the first slot', G, '	// The live entries, not the captured ones: writes went on.\n', '	s.volumeBytes.Store(size)\n'),
 ('the captured entries stay', G, 'entries = withNewChunks(v.mapEntries.all(), shape.chunks)\n	v.mapEntries', 'v.mapEntries'),
 ('no entries for the new chunks', G, 'for uint64(len(entries)) < chunks {', 'for false && uint64(len(entries)) < chunks {'),
 ('the new chunks are known', G, 'chunkLSNEntryV3{Unknown: true}', 'chunkLSNEntryV3{}'),
 ('the file is not made longer', G, 'if err := s.fd.Truncate(to); err != nil {', 'if err := error(nil); err != nil {'),
 ('the leader role is not taken', G, '	v.syncMu.Lock() // the leader role: no other checkpoint is published until both slots are\n	defer v.syncMu.Unlock()\n', ''),
 ('the descriptor says that it is large already', G, 'if size == s.volumeBytes.Load() {', 'if size == s.v3.pub.current().VolumeSize {'),
 ('smaller is taken', G, 'case size < d.VolumeSize:', 'case false && size < d.VolumeSize:'),
 ('a chunk layer is taken', G, 'case d.LayoutSet || s.chunk.Load() != nil || s.v3.ownedMap == nil || d.MapFormatID != mapFormatIDV1:', 'case s.v3.ownedMap == nil:'),
 ('metadata is taken', G, 'case s.metadata != nil:', 'case false && s.metadata != nil:'),
 ('an installing store is taken', G, 'case d.BaseState == BaseInstalling:', 'case false && d.BaseState == BaseInstalling:'),
 ('a closed store is taken', G, 'case closed:', 'case false && closed:'),
 ('the limit of a new volume is not asked', G, 'if err := geometry.ValidateNewVolumeSize(size); err != nil {', 'if err := geometry.ValidateNewVolumeSize(size); false && err != nil {'),
 ('slots of two sizes are refused', S, '!sameOrGrownV3(older, newer)', '!sameGeometryV3(older, newer)'),
 ('the older slot may be the larger', S, 'if db.SlotGen < da.SlotGen {', 'if false && db.SlotGen < da.SlotGen {'),
 ('a descriptor of another size is not merged', D, '!sameOrGrownV3(*cur, *next)', '!sameGeometryV3(*cur, *next)'),
 ('the fallback of another size is refused at open', U, '!sameOrGrownV3(*fallback, selected)', '!sameGeometryV3(*fallback, selected)'),
 ('the other slot of another size is refused at bind', U, '!sameOrGrownV3(other, current)', '!sameGeometryV3(other, current)'),
 ('the fallback of another size is refused read-only', R, '!sameOrGrownV3(*fallback, d)', '!sameGeometryV3(*fallback, d)'),
 ('a candidate has the size of its owner', U, '	id.VolumeSize = c.volumeSize\n', ''),
 ('the next root has the old size', C, '		identity.VolumeSize = prior.volumeSize\n', ''),
 ('reads take the old size', W, '	maxLBA := s.NumBlocks()\n	if lba >= maxLBA {', '	maxLBA := uint32(growFromForMutation)\n	if lba >= maxLBA {'),
 ('prezero writes over the data', P, 'w, err := f.WriteAt(b, from+int64(base+off))', 'w, err := f.WriteAt(b, int64(base+off))'),

 ('a failed sync of the zeros is not latched', G, 'return s.syncFile(nil, func() error { return prezeroSync(s.fd) })', 'return prezeroSync(s.fd)'),
 ('the old part must be initialized too', P, 'verifyInitializedFile(f, from); err', 'verifyInitializedFile(f, 0); err'),
 ('the next checkpoint does not know of a write during the grow', G, 'snapshotMapEntries(entries, mapEntrySnapshot{}))', 'c.entries)'),
]
M = [m for m in M if 'growFromForMutation' not in m[3]]
