V = 'core/replication/volume.go'
M = [
 ('two copies and sync-all step down', V, 'return acks > 0 && upToDate > max(n-acks, acks)', 'return acks > 0 && upToDate > n-acks'),
 ('only the writes count', V, 'return acks > 0 && upToDate > max(n-acks, acks)', 'return acks > 0 && upToDate > acks-1'),
 ('best-effort steps down', V, 'return acks > 0 && upToDate > max(n-acks, acks)', 'return upToDate > acks'),
 ('replicas without an address do not count', V, 'n, acks := max(len(v.peers), replicas-1), 0', 'n, acks := len(v.peers), 0'),
]
