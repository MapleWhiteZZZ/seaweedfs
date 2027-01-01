F='core/frontend/nvme/node_gate.go'
M=[
('nobody has it: everybody gets in',F,'g.node != "" && g.host.NQN == hostNQN','(g.node == "" || g.host.NQN == hostNQN)'),
('open before the first word',F,'	case !g.known:\n		return false\n','	case !g.known:\n		return true\n'),
('the identifier does not count',F,' && g.host.ID == uuidText(hostID)',''),
('the login of the node before goes on',F,'			ctrl.endLogin(nil)\n',''),
('in force during its last write',F,'			return 0\n','			return t.nodes.number\n'),
('the connect is not checked','core/frontend/nvme/target.go','if !t.nodes.admits(cd.HostNQN, cd.HostID) {','if false {'),
]
