D='core/csi/dead_filesystem.go'
N='core/csi/node.go'
M=[
('no wait',D,'now.Sub(pod.since) >= refusedPublishPause','now.Sub(pod.since) >= 0'),
('the wait starts again at each try',D,'if _, ok := r.pods[target]; ok {','if _, ok := r.pods[target]; ok && target == "" {'),
('a mount that came is not noticed',D,'	defer r.mu.Unlock()\n	delete(r.pods, target)\n}','	defer r.mu.Unlock()\n}'),
('a volume that is not staged any more',D,'			delete(r.pods, target)\n		} else if','		} else if'),
('a pod that is gone is kept',D,'			d.Refused.gone(uid)\n','			_ = uid\n'),
('the log does not say why',D,'refused && why == ""','refused && why != ""'),
('the count ends at once',D,'now.Sub(last.next) > maxPodDeletionPause','now.After(last.next)'),
('the count never ends',D,'now.Sub(last.next) > maxPodDeletionPause','now.Sub(last.next) > maxPodDeletionPause && last.n < 0'),
('a pod that runs is noted',N,'mountErr == nil && !mounted {','mountErr == nil && (mounted || !mounted) {'),
('a refusal is not noted',N,'				s.refused.refused(targetPath, stagingPath, time.Now())\n','				_ = targetPath\n'),
('a publish does not end it',N,'	s.refused.published(targetPath)\n',''),
]
