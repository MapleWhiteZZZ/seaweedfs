F='core/host/master/metrics.go'
P='core/host/master/product_loop.go'
M=[
('a primary that is not ready counts',F,'ok && r.CandidateReady {\n		return 1','ok && (r.CandidateReady || true) {\n		return 1'),
('a stopped volume lacks a primary',F,'if v.Status != ops.ObservationStatusStopped && v.Status != ops.ObservationStatusDeleting {','if v.Status != ops.ObservationStatusDeleting {'),
('a failover that was given up is one',F,'case ask.Intent == authority.IntentRefreshEndpoint, ask.Evidence.Basis == adapter.BasisHeal:','case ask.Intent == authority.IntentRefreshEndpoint:'),
('a volume that is gone keeps its counts',F,'	a.volume = there\n',''),
('a second scrape waits for the first',F,'if tries == 50 {','if tries == 50000 {'),
('a cause without an assignment is left out',F,'		for _, cause := range assignmentCauses {\n','		for cause := range n.cause {\n'),
('an assignment is not counted',P,'	h.assigned.note(event.Info.VolumeID, assignmentCause(event.Ask), time.Now())\n',''),
('a volume newer than the list is forgotten',F,'if n.last.After(since) {','if false {'),
]
