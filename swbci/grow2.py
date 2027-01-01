H='core/frontend/durable/headroom.go'; P='core/frontend/durable/provider.go'
M=[
('a stopped store is served',H,'	if stopped := ws.Stopped(); stopped != nil {\n','	if stopped := ws.Stopped(); false {\n'),
('the error is not returned',P,'			h.backend.setRecoveryFailure(report.Evidence, err)\n			return report, err\n','			h.backend.setRecoveryFailure(report.Evidence, err)\n'),
('blocks of 4096 bytes',H,'p.cfg.GrowToBlocks\n','p.cfg.GrowToBlocks*4096/blockSize\n'),
]
