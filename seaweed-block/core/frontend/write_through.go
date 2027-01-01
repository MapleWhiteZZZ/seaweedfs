package frontend

import "context"

// WriteThrougher is an optional part of a Backend: it says whether the volume
// has a volatile write cache.
type WriteThrougher interface {
	// WriteThrough reports whether a write that succeeds is as durable as
	// after a Sync. It does not change while the volume serves.
	WriteThrough() bool
}

// WritesThrough reports whether b completes a write only once it is durable.
// The guest is then told that the volume has no volatile write cache.
func WritesThrough(b any) bool {
	w, ok := b.(WriteThrougher)
	return ok && w.WriteThrough()
}

// SyncFUA makes a write with FUA, which b has just completed, durable. On a
// volume that writes through it is already: another Sync would wait once more
// for the other replicas.
func SyncFUA(ctx context.Context, b interface{ Sync(context.Context) error }) error {
	if WritesThrough(b) {
		return nil
	}
	return b.Sync(ctx)
}
