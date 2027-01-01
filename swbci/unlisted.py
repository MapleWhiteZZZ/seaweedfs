H='core/host/volume/host.go'
M=[
('another primary under the same numbers',H,'before.GetReplicaId() != fact.GetReplicaId() || ',''),
('any epoch',H,'before.GetEpoch() != fact.GetEpoch() || ',''),
('any endpoint version',H,' || before.GetEndpointVersion() != fact.GetEndpointVersion()',''),
('a role that it does not have',H,'h.selfRole == selfRoleReplica && h.selfEpoch == fact.GetEpoch()','h.selfEpoch == fact.GetEpoch()'),
('a role of another epoch',H,'return h.selfRole == selfRoleReplica && h.selfEpoch == fact.GetEpoch()','return h.selfRole == selfRoleReplica'),
('the line before is read after it is replaced',H,'		before := h.LastOtherLine()\n		h.recordOtherLine(fact)','		h.recordOtherLine(fact)\n		before := h.LastOtherLine()'),
('never kept',H,'if h.supportsLine(before, fact) {','if false && h.supportsLine(before, fact) {'),
]
