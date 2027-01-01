v, d = 'core/host/volume/', 'core/frontend/durable/storage_adapter.go'
M = [
    ('the primary serves on', v + 'projection_bridge.go', ' || v.storeStopped() != "" {', ' {'),
    ('blockmaster is not told', v + 'recovery_watchdog.go', 'if why := h.StoreStopped(); why != "" {', 'if why := h.StoreStopped(); false && why != "" {'),
    ('it stops where nobody takes over', v + 'recovery_watchdog.go', 'if !h.supporting.Load() && !s.AnotherCanTakeOver() {', 'if false {'),
    ('it goes on again', v + 'recovery_watchdog.go', 'if h.steppedDown.CompareAndSwap(false, true) {', 'if h.steppedDown.Load() {'),
    ('a supporting replica goes on', v + 'recovery_watchdog.go', 'if !h.supporting.Load() && !s.AnotherCanTakeOver() {', 'if !s.AnotherCanTakeOver() {'),
    ('ready for promotion', v + 'probe_round.go', 'if h.rebuildRetainedBase() || h.StoreStopped() != "" {', 'if h.rebuildRetainedBase() {'),
    ('the guest gets the error of the write', d, 'defer func() { writeErr = b.askNextPrimary(writeErr) }()', ''),
    ('the guest gets the error of the sync', d, 'defer func() { syncErr = b.askNextPrimary(syncErr) }()', ''),
    ('the error of the only copy is hidden', d, ' || b.lineageCheck() == nil {', ' {'),
]
