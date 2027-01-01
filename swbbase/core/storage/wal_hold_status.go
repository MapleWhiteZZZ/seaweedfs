package storage

import "sync/atomic"

// WALHoldStatus is diagnostic back-pressure health, not authority or admission.
// Counters are cumulative for this open; changing them grants no capacity.
type WALHoldStatus struct {
	OpenSequence   uint64 // process-local store-open observation scope; compare with the status process identity
	ReclaimedBytes uint64
	ExtentBytes    uint64
	Degraded       bool
	Reason         string
	ActiveWaiters  int64
	Commands       uint64
	StallAnswers   uint64
	CapAnswers     uint64
	WaitNanos      uint64
	LastWaitNanos  int64
	LastReason     string
	FlusherPhase   string
	UsedBytes      uint64 // log space in use, as a write or the flusher last saw it
	SizeBytes      uint64 // size of the log; 0 until then
}
type walHoldEvent struct {
	Reason    string
	WaitNanos int64
}

var nextWALHoldScope atomic.Uint64

type walHoldInstrumentation struct {
	scope                             atomic.Uint64
	active                            atomic.Int64
	commands, stalls, caps, waitNanos atomic.Uint64
	degraded                          atomic.Pointer[ReclaimProgress]
	last                              atomic.Pointer[walHoldEvent]
	used, size                        atomic.Uint64
}

// sampled keeps how full the log is, for a status that takes no lock.
func (w *walHoldInstrumentation) sampled(used, size uint64) {
	w.used.Store(used)
	w.size.Store(size)
}

func (s *WALStore) WALHoldStatus() WALHoldStatus {
	scope := s.walHold.scope.Load()
	if scope == 0 {
		s.walHold.scope.CompareAndSwap(0, nextWALHoldScope.Add(1))
		scope = s.walHold.scope.Load()
	}
	p := s.ReclaimProgress()
	d := s.walHold.degraded.Load()
	if d != nil && (p.ReclaimedBytes > d.ReclaimedBytes || p.ExtentBytes > d.ExtentBytes) {
		s.walHold.degraded.CompareAndSwap(d, nil)
		d = s.walHold.degraded.Load()
	}
	st := WALHoldStatus{OpenSequence: scope, ReclaimedBytes: p.ReclaimedBytes, ExtentBytes: p.ExtentBytes, Degraded: d != nil, ActiveWaiters: s.walHold.active.Load(), Commands: s.walHold.commands.Load(), StallAnswers: s.walHold.stalls.Load(), CapAnswers: s.walHold.caps.Load(), WaitNanos: s.walHold.waitNanos.Load(), FlusherPhase: p.Phase, UsedBytes: s.walHold.used.Load(), SizeBytes: s.walHold.size.Load()}
	if st.Degraded {
		st.Reason = string(walReclaimStalled)
	}
	if e := s.walHold.last.Load(); e != nil {
		st.LastReason = e.Reason
		st.LastWaitNanos = e.WaitNanos
	}
	return st
}
