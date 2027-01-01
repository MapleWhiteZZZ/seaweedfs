p, r = 'core/host/master/product_loop.go', 'core/host/master/probe_round.go'
M = [
    ('one survivor is enough', p, 'return peerCount - required + 1', 'return 1'),
    ('a survivor that did not answer the fence counts', p, 'return c.Floor == fencedEpoch && c.TableValid', 'return true'),
    ('the highest end is not asked for', p, 'if !counted[c.ReplicaID] || positionOf(c) != best {', 'if !counted[c.ReplicaID] {'),
    ('a healthy primary is replaced', p, 'replacing := replaceWanted && !bootGrace', 'replacing := !bootGrace'),
]
