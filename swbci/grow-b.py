G, S = 'core/storage/grow_v3.go', 'core/storage/superblock_v3.go'
M = [
 ('one slot only', G, '	if _, err := v.pub.publish(nil, nil, nil); err != nil {\n		return err\n	}\n', ''),
 ('new blocks in range after the first slot', G, '	// The live entries, not the captured ones: writes went on.\n', '	s.volumeBytes.Store(size)\n'),
 ('the captured entries stay', G, 'entries = withNewChunks(v.mapEntries.all(), shape.chunks)\n	v.mapEntries', 'v.mapEntries'),
 ('the limit of a new volume is not asked', G, 'if err := geometry.ValidateNewVolumeSize(size); err != nil {', 'if err := geometry.ValidateNewVolumeSize(size); false && err != nil {'),
 ('the older slot may be the larger', S, 'if db.SlotGen < da.SlotGen {', 'if false && db.SlotGen < da.SlotGen {'),
 ('slots of two sizes are refused', S, '!sameOrGrownV3(older, newer)', '!sameGeometryV3(older, newer)'),
]
