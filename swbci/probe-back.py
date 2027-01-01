P='core/replication/peer.go'; L='core/replication/probe_loop.go'
M=[
('no rate limit',P,'|| now.Sub(p.probeRetriedAt) < p.cooldownCfg.Base {','|| now.Sub(p.probeRetriedAt) < 0 {'),
('the failures are kept',P,'	p.probeFailureCount = 0\n	p.probeNextEligible = time.Time{}\n	return true\n','	p.probeNextEligible = time.Time{}\n	return true\n'),
('no retry window',P,'	p.probeRetryUntil = now.Add(probeRetryWindow)\n',''),
('the pause in the window is the base',P,'		p.probeNextEligible = now.Add(probeRetryPause)\n','		p.probeNextEligible = now.Add(p.cooldownCfg.Base)\n'),
('failures in the window count',P,'		p.probeNextEligible = now.Add(probeRetryPause)\n','		p.probeFailureCount++\n		p.probeNextEligible = now.Add(probeRetryPause)\n'),
('a success keeps the window',P,'		p.probeRetryUntil = time.Time{}\n		return\n','		return\n'),
('the loop does not wake itself',L,'			soon = time.After(probeRetryPause)\n','			_ = probeRetryPause\n'),
('the wake probes every peer',L,'			l.probe(l.retryingPeers())\n','			l.probe(l.peersFn())\n'),
]
