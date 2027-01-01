H='core/host/volume/host.go'
M=[
('another primary',H,' &&\n		before.GetReplicaId() == fact.GetReplicaId()',''),
('any endpoint version',H,' && before.GetEndpointVersion() == fact.GetEndpointVersion()\n','\n'),
('a role that it does not have',H,'return h.selfRole == selfRoleReplica && h.selfEpoch','return h.selfEpoch'),
('a role of another epoch',H,'h.selfRole == selfRoleReplica && h.selfEpoch == fact.GetEpoch() &&','h.selfRole == selfRoleReplica &&'),
('the line before is read after it is replaced',H,'		before := h.LastOtherLine()\n		h.recordOtherLine(fact)','		h.recordOtherLine(fact)\n		before := h.LastOtherLine()'),
('never kept',H,'if h.supportsLine(before, fact) {','if false && h.supportsLine(before, fact) {'),
]
