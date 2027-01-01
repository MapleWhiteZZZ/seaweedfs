B='cmd/blockmaster/peers.go'
M=[
('no peer dir',B,'if f.peerDir == "" {','if false {'),
('no lifecycle store',B,'if f.lifecycleStore == "" {','if false {'),
('with workspace rpc',B,'if f.workspaceRPC {','if false {'),
('plaintext between hosts',B,'if !f.auth.enabled() {','if false {'),
('port 0',B,'err != nil || port == "0"','err != nil || port == "x"'),
('peer flags alone',B,'if f.peerSelf != "" || f.peerDir != "" {','if false {'),
('any own address',B,'if len(own) != 1 {','if len(own) < 1 {'),
('unspecified listen is passed on',B,'host == "" || ip != nil && ip.IsUnspecified()','host == "" && ip != nil'),
('a marked store without peers',B,'err != nil || marked {','err != nil && marked {'),
('changes do not go to the peers',B,'	statelog.Use(p.Commit)\n','	_ = statelog.Use\n'),
('forward goes on',B,'	forward.Stop()\n','	_ = forward\n'),
]
