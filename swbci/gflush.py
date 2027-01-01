F='core/replication/peer_work_queue.go'
M=[
('the barriers are not one',F,'for size := 0; behind > 0 && size','for size := 0; behind > 99 && size'),
('the target of the first counts',F,'			target = max(target, work.targetLSN)\n',''),
('the target of the last counts',F,'			target = max(target, work.targetLSN)\n','			target = work.targetLSN\n'),
('a lone barrier lets the writes go first',F,'for size := 0; behind > 0 && size','for size := 0; len(q.jobs) > 0 && size'),
('no bound',F,'size < barrierBatchBytes && ',''),
('only the first is answered',F,'	for _, work := range batch {\n','	for _, work := range batch[:1] {\n'),
('a failed write does not end the batch',F,'				behind = 0\n','				_ = behind\n'),
('a barrier is counted after it was taken',F,'		q.barriers--\n','		_ = q.barriers\n'),
]
