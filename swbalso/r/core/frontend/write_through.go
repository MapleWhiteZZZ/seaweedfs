package frontend

import (
	"context"
	"sync"
	"time"
)

// WriteThrougher is an optional part of a Backend: it says whether the volume
// has a volatile write cache.
type WriteThrougher interface {
	// WriteThrough reports whether a write that succeeds is as durable as
	// after a Sync. It does not change while the volume serves.
	WriteThrough() bool
}

// WritesThrough reports whether b completes a write only once it is durable.
// The guest is then told that the volume has no volatile write cache, and a
// write with FUA needs no Sync of its own.
//
// Its host may go on at the volume's next primary, which has every write that
// was answered. So a replica that does not serve the volume gives the host no
// answer: it ends the connection, and takes none. The host connects again and
// sends its open commands again; an error would reach the guest.
func WritesThrough(b any) bool {
	w, ok := b.(WriteThrougher)
	return ok && w.WriteThrough()
}

// refusedAtMost is how long a host of a volume that writes through is told that
// the volume lacks the replicas for a write. A Linux NVMe/TCP host asks six
// times, a second apart, and then the guest has an I/O error. Without a
// connection it waits for as long as its administrator chose, and it finds the
// new primary if there is one. A change of the replica set takes less, and must
// not cost a connection.
const refusedAtMost = 2 * time.Second

// Refusals follows how the writes and flushes of a volume that writes through
// end. The connections of a target share one.
type Refusals struct {
	mu    sync.Mutex
	done  time.Time // when the last one completed
	since time.Time // when the first one after it was refused; zero: none was
}

// Note records the end of a write or a flush: it completed, or it was refused
// for lack of replicas (BackendErrorNotReady). It reports whether the host must
// connect again: for refusedAtMost there were refusals only. One that found no
// room in the log (BackendErrorBusy) is neither: a new connection does not help.
func (r *Refusals) Note(refused bool) (tooLong bool) { return r.note(time.Now(), refused) }

func (r *Refusals) note(now time.Time, refused bool) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !refused {
		r.done, r.since = now, time.Time{}
	} else if r.since.IsZero() {
		r.since = now
	}
	return refused && now.Sub(r.since) >= refusedAtMost
}

// Take returns why b takes no host now. A volume that writes through takes one
// only while its writes can complete: a flush gets through. The other replicas
// refuse it to a primary that was replaced, also when it does not know that yet.
// A new primary may have to wait for them a little: that is shorter than the
// time after which a refused host comes again.
func (r *Refusals) Take(ctx context.Context, b Backend) error {
	if !WritesThrough(b) || r.completes() {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, refusedAtMost)
	defer cancel()
	for pause := refusedAtMost / 20; ; pause *= 2 {
		err := b.Sync(ctx)
		if err == nil {
			r.Note(false)
			return nil
		}
		if class := ClassifyBackendError(ctx, err); ctx.Err() != nil || class != BackendErrorNotReady && class != BackendErrorBusy {
			return err
		}
		select {
		case <-time.After(pause):
		case <-ctx.Done():
			return err
		}
	}
}

// completes reports whether the last command completed, a moment ago: a host
// opens many connections at once.
func (r *Refusals) completes() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.since.IsZero() && time.Since(r.done) < refusedAtMost
}
