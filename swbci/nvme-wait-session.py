S='core/frontend/nvme/session.go'
M=[
('a flush does not ask for the hold',S,'s.handler.Handle(frontend.WithReplicaHold(ctx, req.receivedAt), IOCommand{','s.handler.Handle(ctx, IOCommand{'),
('a discard does not',S,'frontend.WithBackendWriteBudget(frontend.WithReplicaHold(ctx, req.receivedAt), req.receivedAt,','frontend.WithBackendWriteBudget(ctx, req.receivedAt,'),
]
