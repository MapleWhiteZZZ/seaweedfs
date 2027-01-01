F='core/host/master/unknown_volume.go'
L='cmd/blockmaster/launcher_replicas.go'
M=[
('a pass on foreign records goes on, as on master',L,'if !unknown {','if !unknown || unknown {'),
('it starts what is wanted',L,'return nil, slices.DeleteFunc(','return wanted, slices.DeleteFunc('),
('a volume that is deleted now stays unknown',F,' || !recorded && stores.Volumes.Deleted(volumeID)',' || recorded && false'),
('a recorded deletion does not count',F,'stores.Deletions.Reserved(volumeID) || ',''),
('a volume that was made again counts as deleted',F,'!recorded && stores.Volumes','(recorded || !recorded) && stores.Volumes'),
]
