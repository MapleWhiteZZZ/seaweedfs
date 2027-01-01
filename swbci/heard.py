F='core/host/master/primary_loss.go'; G='core/host/master/product_loop.go'
M=[
('a report does not clear what was left out',F,'l.silent, l.left = silent, 0','l.silent = silent'),
('the window starts afresh instead',F,'l.left += now.Sub(latest(l.tick, l.silent))','l.silent, l.left = now, 0'),
('silent for a whole window, not half',F,'> window/2','> window'),
('the other replicas do not matter',F,'return s.ReplicaID != cur.ReplicaID && now.Sub','return false && s.ReplicaID != cur.ReplicaID && now.Sub'),
('out of the snapshot counts',F,'othersHeard := !l.tick.Before(prevTick) && ','othersHeard := '),
('a long silent primary counts as heard',F,'silent.After(floor) && now.Sub(silent) < window','silent.After(floor)'),
('a report before the probe does not end a loss',G,'out.server, servers, lost = &server, map[string]authority.ServerObservation{server.ServerID: server}, false','out.server, servers = &server, map[string]authority.ServerObservation{server.ServerID: server}'),
('a report during the probe does not end a loss',G,'if !currentAcceptable && !bootGrace && refresh() {','if !currentAcceptable && !lost && !bootGrace && refresh() {'),
]
