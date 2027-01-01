W=('statelog.Write(','_ = statelog.Write; (func(string, []byte) {})(')
D=('statelog.Remove(','_ = statelog.Remove; (func(string) {})(')
L='core/lifecycle/'
A='core/authority/'
M=[
('authority record',A+'authority_store_file.go',*W),
('authority removal',A+'authority_store_file.go',*D),
('lost range',A+'workspace_lost_range.go',*W),
('attestations','core/host/master/store_attestation.go',*W),
('reservations',L+'deletion_reservations.go',*W),
('volume removal',L+'store.go',*D),
('node removal',L+'node_inventory.go',*D),
('placement removal',L+'placement_intent.go',*D),
('record batch',L+'record_file.go','statelog.Batch(changes)','_ = statelog.Batch'),
('record',L+'record_file.go',*W),
('bindings',L+'workspace_bindings.go',*W),
]
