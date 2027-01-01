D='core/csi/dead_filesystem.go'
N='core/csi/node.go'
M=[
('no wait',D,'now.Sub(pod.since) < refusedPublishPause','now.Sub(pod.since) < 0'),
('the wait starts again at each try',D,'if _, ok := r.pods[target]; ok {','if _, ok := r.pods[target]; ok && target == "" {'),
('a mount that came is not noticed',D,'	defer r.mu.Unlock()\n	delete(r.pods, target)\n}','	defer r.mu.Unlock()\n}'),
('a volume that is not staged any more',D,'		case !ok || dead[device]','		case !ok:\n		case dead[device]'),
('a path that is back',D,'(pod.again == nil || pod.again(ctx) == nil)','pod.again == nil'),
('a path that is back does not end the wait',D,'			r.published(target)\n','			_ = target\n'),
('another pod has the mount',D,'(used[device] || now.Sub','(false || now.Sub'),
('the directory is a link',D,'staged[stagingOf(pod.staging)]','staged[pod.staging]'),
('an operation in progress is a refusal',N,'					return nil // not known','					return err // not known'),
('the paths are not asked again',N,'				return s.checkMountedReplicatedPaths(ctx, volumeID, stagingPath, rf)','				return errors.New("no")'),
('a pod that is gone is kept',D,'			d.Refused.gone(uid)\n','			_ = uid\n'),
('the log does not say why',D,'refused && why == ""','refused && why != ""'),
('the count ends at once',D,'now.Sub(last.next) > maxPodDeletionPause','now.After(last.next)'),
('the count never ends',D,'now.Sub(last.next) > maxPodDeletionPause','now.Sub(last.next) > maxPodDeletionPause && last.n < 0'),
('a pod that runs is noted',N,'err == nil && !mounted {\n		s.refused','err == nil && (mounted || !mounted) {\n		s.refused'),
('a refusal is not noted',N,'s.noteRefusedPublish(ctx, targetPath, stagingPath, func','(&NodeServer{mountUtil: s.mountUtil}).noteRefusedPublish(ctx, targetPath, stagingPath, func'),
('a publish does not end it',N,'	s.refused.published(targetPath)\n',''),
('a stopped filesystem whose path is back',D,'!ok || dead[device] == "" && (','!ok || ('),
('no filesystem that stopped and nothing to ask',D,'(pod.again == nil || pod.again(ctx) == nil)','(pod.again != nil && pod.again(ctx) == nil)'),
('a stopped filesystem is not noted',N,'		s.noteRefusedPublish(ctx, targetPath, stagingPath, nil)\n',''),
]
