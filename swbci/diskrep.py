v = 'core/replication/volume.go'
M = [
    ('one less is enough', v, 'return upToDate > n-acks', 'return upToDate >= n-acks'),
    ('a quorum is all', v, 'acks = (n + 1) / 2', 'acks = n'),
    ('a peer that is away counts', v, '\t\tif peer.countsTowardAcks() {\n\t\t\tupToDate++', '\t\tif peer != nil {\n\t\t\tupToDate++'),
]
