S='core/authority/snapshot_builder.go'
C='case hasAuthorityLine && expectedSlot.ReplicaID == authorityLine.ReplicaID && len(coveredReplicas) > 0:'
M=[
('any missing replica is fine',S,C,'case hasAuthorityLine && len(coveredReplicas) > 0:'),
('without another replica too',S,C,'case hasAuthorityLine && expectedSlot.ReplicaID == authorityLine.ReplicaID:'),
('without a line too',S,C,'case (!hasAuthorityLine || expectedSlot.ReplicaID == authorityLine.ReplicaID) && len(coveredReplicas) > 0:'),
('a missing primary stays a partial inventory',S,C,'case false && hasAuthorityLine && expectedSlot.ReplicaID == authorityLine.ReplicaID && len(coveredReplicas) > 0:'),
]
