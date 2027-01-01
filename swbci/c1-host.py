V, H = 'core/host/volume/volume_size.go', 'core/host/volume/host.go'
M = [
 ('hosts see less again', V, 'larger := shown > z.shown', 'larger := shown != z.shown'),
 ('a store that could not grow is not tried again', V, '			if refused == "" {\n				continue\n			}', '			continue'),
 ('a replica tells hosts the size of its small store', V, '	z.told.Store(bytes)\n', '	z.told.Store(min(bytes, uint64(z.store.NumBlocks())*blockSize))\n'),
 ('a primary serves with a smaller store', H, 'h.growStore(fact.GetSizeBytes())', 'h.growStore(0)'),
]
