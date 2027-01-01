H='core/replication/health.go'
P='core/replication/peer.go'
V='core/replication/volume.go'
M=[
('half of the replicas is a quorum',H,'h.Required = h.Replicas/2 + 1','h.Required = (h.Replicas + 1) / 2'),
('a replica that has not answered is behind',H,'if h.Answered && flushed > p.end {','if flushed > p.end {'),
('the lock is waited for',H,'if tries == 20 {','if tries == 20000 {'),
('the end that a barrier told is not noted',P,'	p.storeID = ack.StoreID\n	p.end, p.answered = ack.AchievedLSN, true\n	p.mu.Unlock()\n	return ack, nil\n','	p.storeID = ack.StoreID\n	p.mu.Unlock()\n	return ack, nil\n'),
('new peers are not measured against this store',V,'	v.flushed = frontier\n',''),
]
