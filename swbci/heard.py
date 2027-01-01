F='core/host/master/primary_loss.go'; G='core/host/master/product_loop.go'
M=[
('a report does not clear what was left out',F,'l.silent, l.left = silent, 0','l.silent = silent'),
('silent for a whole window, not half',F,'now, window/2)','now, window)'),
('the other replicas do not matter',F,'if others-silent < needed {','if false && others-silent < needed {'),
('any replica that is away stops the clock',F,'if others-silent < needed {','if silent > 0 && needed > 0 {'),
('only when all are away',F,'if others-silent < needed {','if others-silent < 1 && needed > 0 {'),
('the profile is not asked',F,'profile := h.lineAckProfile()','profile := "sync_all"'),
('the profile is always a quorum',F,'profile := h.lineAckProfile()','profile := "sync_quorum"'),
('out of the snapshot nobody is heard',F,'if !inSnapshot[volume] {','if false && !inSnapshot[volume] {'),
('two silences are added up',F,'			sum += e.at.Sub(edges[i-1].at)\n','			sum += e.at.Sub(edges[i-1].at) * time.Duration(silent)\n'),
('a replica never comes back',F,'edge{end, -1}','edge{end, 0}'),
('a long silent primary counts as heard',F,'silent.After(floor) && now.Sub(silent) < window','silent.After(floor)'),
('the time before the primary fell silent is left out',F,'latest(l.tick, l.silent), now','l.tick, now'),
('a loss at any epoch',F,'l.epoch == epoch && last.After(l.silent)','last.After(l.silent)'),
('an old report ends a loss',F,'l.epoch == epoch && last.After(l.silent)','l.epoch == epoch && !last.IsZero()'),
('the report of another volume ends a loss',G,'if lost && !h.primaryReportedSinceLoss(','if false && !h.primaryReportedSinceLoss('),
('a report during the probe does not end a loss',G,'kept = ok && result.CurrentKnown && result.Current.Ready','kept = false'),
('the answer to the probe does not count',G,'kept = ok && result.CurrentKnown && result.Current.Ready','kept = true'),
('an answer that did not come',G,'kept = ok && result.CurrentKnown && result.Current.Ready','kept = ok && result.Current.Ready'),
('the loss of an acceptable primary does not end',G,'kept = ok && result.CurrentKnown && result.Current.Ready','kept = !currentAcceptable && ok && result.CurrentKnown && result.Current.Ready'),
]
# not in the list: `lost` stays true after refresh(). The same read after the probe decides then, so only one probe more is sent.
