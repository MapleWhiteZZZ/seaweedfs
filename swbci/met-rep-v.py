F='core/host/volume/metrics.go'
E='core/host/volume/peer_command_executor.go'
M=[
('a replica tells peers too',F,'if p.Healthy && peers != nil {','if peers != nil {'),
('a target that does not listen yet serves',F,'src != nil && !pending && src.AdmitsIO(id) == nil','src != nil && (pending || !pending) && src.AdmitsIO(id) == nil'),
('the end that a probe told is not noted',E,'		p.peer.NoteEnd(r.ReplicaFlushedLSN)\n',''),
]
