A, C, L, S = 'core/frontend/nvme/admin_features.go', 'core/frontend/nvme/controller.go', 'core/frontend/nvme/admin_log.go', 'core/frontend/nvme/session.go'
M = [
 ('a notice before the host has read the page', C, 'size == c.sizeTold || c.sizeMasked ||', 'size == c.sizeTold ||'),
 ('a notice that the host switched off', C, 'c.sizeMasked || c.aenDisabled&optionalAsyncEventNamespace != 0', 'c.sizeMasked'),
 ('a read that fails ends the event', L, 'if offset < changedNSLogSize && req.capsule', 'if req.capsule'),
 ('a read that retains the event ends it', L, 'offset < changedNSLogSize && req.capsule.D10&retainAsyncEvent == 0', 'offset < changedNSLogSize'),
 ('no further notice after a read', C, 'c.sizeTold, c.sizeMasked = size, false', 'c.sizeTold = size'),
 ('a notice of the size of Connect', S, '		ctrl.tellSize(s.handler.VolumeSize())\n', ''),
 ('every volume offers the notice', A, 'if s.handler.sizeChanges {', 'if true {'),
 ('the page lists the namespace always', L, '	if changed {\n		binary', '	_ = changed\n	if true {\n		binary'),
]
