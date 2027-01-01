S='core/recovery/sender.go'
H='core/replication/health.go'
M=[
('the size is not told at the start',S,'	s.coordinator.RecordBase(s.replicaID, 0, numBlocks)\n',''),
('nothing is told on the way',S,'			s.coordinator.RecordBase(s.replicaID, lba+1, numBlocks)\n',''),
('the end is not told',S,'	s.coordinator.RecordBase(s.replicaID, numBlocks, numBlocks)\n	return nil\n','	return nil\n'),
('sent and size change places',H,'h.RebuildSent, h.RebuildSize = p.executor','h.RebuildSize, h.RebuildSent = p.executor'),
]
