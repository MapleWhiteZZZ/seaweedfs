V, H = 'core/host/volume/volume_size.go', 'core/host/volume/host.go'
M = [
 ('hosts see less again', V, 'larger := shown > z.shown', 'larger := shown != z.shown'),
 ('a store that could not grow is not tried again', V, '			if refused == "" {\n				continue\n			}', '			continue'),
 ('a replica tells hosts the size of its small store', V, '	z.told.Store(bytes)\n', '	z.told.Store(min(bytes, uint64(z.store.NumBlocks())*blockSize))\n'),
 ('a primary serves with a smaller store', H, 'h.growStore(fact.GetSizeBytes(), true)', 'h.growStore(0, true)'),
 ('a size is served before an assignment', V, '	if z.heard {\n', '	if true {\n'),
 ('only an assignment with sizes counts', V, '	z.heard = true\n	if shown == 0 {', '	z.heard = shown != 0\n	if shown == 0 {'),
 ('a primary waits for the grow although its store has the blocks', V, '	if has() {\n		return nil\n	}\n	if hurry {', '	if hurry {'),
 ('a primary waits for prezero', H, 'h.growStore(fact.GetSizeBytes(), true)', 'h.growStore(fact.GetSizeBytes(), false)'),
]
