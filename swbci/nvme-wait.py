H='core/frontend/durable/replica_hold.go'; A='core/frontend/durable/storage_adapter.go'
M=[
('held on every transport',H,'	arrival, ok := frontend.ReplicaHoldArrival(ctx)\n	if !ok {\n		return nil\n','	arrival, ok := frontend.ReplicaHoldArrival(ctx)\n	if !ok {\n		arrival = time.Now()\n'),
('a write is not held',A,'	if err := b.awaitReplicas(ctx); err != nil {\n		return 0, err\n	}\n',''),
('a write is held after its admission',A,'	if err := b.awaitReplicas(ctx); err != nil {\n		return 0, err\n	}\n	release, err := b.admitAfterAttach(ctx)\n','	release, err := b.admitAfterAttach(ctx)\n	if err == nil {\n		err = b.awaitReplicas(ctx)\n	}\n'),
('a closed gate does not end the hold',H,' && b.gate() == nil',''),
('the hold runs from now',H,'	ctx, cancel := context.WithDeadline(ctx, arrival.Add(b.walHold.MaxHold))\n	defer cancel()\n	poll := time.NewTicker(replicaPoll)\n	defer poll.Stop()\n	for frontend.RefusedForNow(refusal)','	_ = arrival\n	ctx, cancel := context.WithDeadline(ctx, time.Now().Add(b.walHold.MaxHold))\n	defer cancel()\n	poll := time.NewTicker(replicaPoll)\n	defer poll.Stop()\n	for frontend.RefusedForNow(refusal)'),
('any refusal is held','core/frontend/error_class.go','	return isTransientRefusal(err) && !hasPermanentBackendCause(err)','	return isTransientRefusal(err)'),
('the last sync hides the reason',H,'		if again != nil && ctx.Err() != nil {\n','		if false {\n'),
('a flush does not ask for the hold','core/frontend/nvme/session.go','s.handler.Handle(frontend.WithReplicaHold(ctx, req.receivedAt), IOCommand{','s.handler.Handle(ctx, IOCommand{'),
]
