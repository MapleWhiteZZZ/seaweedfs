v, d = 'core/host/volume/', 'core/frontend/durable/storage_adapter.go'
M = [
    ('the primary serves on', v + 'projection_bridge.go', ' || v.storeStopped() != "" {', ' {'),
    ('blockmaster is not told', v + 'recovery_watchdog.go', 'if why := h.StoreStopped(); why != "" {', 'if why := h.StoreStopped(); false && why != "" {'),
    ('the only copy stops too', v + 'recovery_watchdog.go', 'err == nil || !h.selfHasPeers.Load() || ', 'err == nil || '),
    ('best-effort as the flag spells it stops', v + 'recovery_watchdog.go', 'canonicalAckProfile(h.cfg.AckProfile) == "best_effort" {', 'h.cfg.AckProfile == "best_effort" {'),
    ('best-effort stops too', v + 'recovery_watchdog.go', ' || canonicalAckProfile(h.cfg.AckProfile) == "best_effort" {', ' {'),
    ('ready for promotion', v + 'probe_round.go', 'if h.rebuildRetainedBase() || h.StoreStopped() != "" {', 'if h.rebuildRetainedBase() {'),
    ('the guest gets the error of the write', d, 'defer func() { writeErr = b.askNextPrimary(writeErr) }()', ''),
    ('the guest gets the error of the sync', d, 'defer func() { syncErr = b.askNextPrimary(syncErr) }()', ''),
    ('the error of the only copy is hidden', d, ' || b.lineageCheck() == nil {', ' {'),
]
