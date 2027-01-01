# served: with one count missing, the kept set goes stale
F = 'core/host/master/format_gate.go'
M = [
    ('authority lines not counted', F, 'facts := servedFacts{lines: h.Publisher().StateRevision(), noWork: h.noWorkChanges.Load()}', 'facts := servedFacts{noWork: h.noWorkChanges.Load()}'),
    ('deletion proofs not counted', F, 'facts := servedFacts{lines: h.Publisher().StateRevision(), noWork: h.noWorkChanges.Load()}', 'facts := servedFacts{lines: h.Publisher().StateRevision()}'),
    ('volume records not counted', F, 'facts.volumes, facts.placements = h.lifecycle.Volumes.Revision(), h.lifecycle.Placements.Revision()', 'facts.placements = h.lifecycle.Placements.Revision()'),
    ('placements not counted', F, 'facts.volumes, facts.placements = h.lifecycle.Volumes.Revision(), h.lifecycle.Placements.Revision()', 'facts.volumes = h.lifecycle.Volumes.Revision()'),
    ('the kept set is never used', F, 'made = made && s.facts == facts', 'made = false'),
    ('only the server asked last is kept', F, 'if s.byServer == nil || s.facts != facts {', 'if true {'),
    ('the kept set is used forever', F, 'made = made && s.facts == facts', '_ = facts'),
]
