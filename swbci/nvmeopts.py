L='core/csi/linux_util.go'
N='core/csi/node.go'
M=[
('a single replica is given up sooner too',L,'	if replicated {\n		// docs','	if true {\n		// docs'),
('a replicated volume waits as the kernel does',L,'	if replicated {\n		// docs','	if false {\n		// docs'),
('other loss timeout',L,'"--ctrl-loss-tmo=180"','"--ctrl-loss-tmo=600"'),
('other reconnect delay',L,'"--reconnect-delay=2"','"--reconnect-delay=10"'),
('the stage swaps the two',N,'Connect(ctx, nvmeTransport, addr, nqn, !singleReplicaVolume(replicationFactor))','Connect(ctx, nvmeTransport, addr, nqn, singleReplicaVolume(replicationFactor))'),
('a mounted single replica is given up sooner',N,'	const replicated = false','	const replicated = true'),
]
