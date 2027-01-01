P='core/host/master/product_loop.go'
L='core/lifecycle/planner.go'
M=[
('never logged',P,'		h.noteUnplaced(reconciled)\n',''),
('logged at every tick',P,'		if reason != last[r.VolumeID] {','		if reason != last[r.VolumeID] || true {'),
('a failed write is logged for each new text',P,'why, reason := r.Err.Error(), "failed"','why, reason := r.Err.Error(), r.Err.Error()'),
('the reason is not remembered as gone',P,'	now := map[string]string{}\n	for _, r := range results {\n		if r.Err == nil {','	now := map[string]string{}\n	for k, v := range last {\n		now[k] = v\n	}\n	for _, r := range results {\n		if r.Err == nil {'),
('no reasons of the servers',P,'			for _, c := range r.Plan.Conflicts {','			for _, c := range r.Plan.Conflicts[:0] {'),
('a failed write is not logged',P,'		if r.Err == nil {\n			continue\n		}\n		why','		if !errors.Is(r.Err, lifecycle.ErrInsufficientPlacementCandidates) {\n			continue\n		}\n		why'),
('the smallest pool',L,'free = max(free, pool.FreeBytes)','free = pool.FreeBytes'),
]
