package durable

import (
	"context"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
)

// replicaPoll is how often a held command looks whether its replicas are back.
const replicaPoll = 100 * time.Millisecond

// writeRefusal is why the replicas could not acknowledge a write now, or nil.
func (b *StorageBackend) writeRefusal() error {
	b.mu.Lock()
	admitter, asks := b.observer.(WriteAdmitter)
	asks = asks && b.writeAck == WriteAckRequireObserverAck
	b.mu.Unlock()
	if !asks {
		return nil
	}
	return admitter.AdmitWrite()
}

// awaitReplicas holds a command while too few replicas could acknowledge a
// write, if its transport lets it wait (frontend.WithReplicaHold), until the
// hold is over (WALHoldConfig.MaxHold after its arrival). Nothing of the command
// is stored yet, and it is not admitted yet: a stop does not wait for it. An
// error is the refusal of the replicas at the end of the hold. nil means go on:
// the replicas are back, or the gate that comes next refuses the command.
func (b *StorageBackend) awaitReplicas(ctx context.Context) error {
	arrival, ok := frontend.ReplicaHoldArrival(ctx)
	if !ok {
		return nil
	}
	refusal := b.writeRefusal()
	if !frontend.RefusedForNow(refusal) {
		return nil
	}
	ctx, cancel := context.WithDeadline(ctx, arrival.Add(b.walHold.MaxHold))
	defer cancel()
	poll := time.NewTicker(replicaPoll)
	defer poll.Stop()
	for frontend.RefusedForNow(refusal) && b.gate() == nil {
		select {
		case <-ctx.Done():
			return replicationWriteError(ctx, refusal)
		case <-poll.C:
		}
		refusal = b.writeRefusal()
	}
	return nil
}

// syncHeld takes the answer to a sync. If too few replicas acknowledged it, and
// its transport lets it wait, it syncs again once they are back, until the hold
// is over. A sync stores nothing, so it can be done twice.
func (b *StorageBackend) syncHeld(ctx context.Context, err error) error {
	arrival, ok := frontend.ReplicaHoldArrival(ctx)
	if !ok || !frontend.RefusedForNow(err) {
		return err
	}
	ctx, cancel := context.WithDeadline(ctx, arrival.Add(b.walHold.MaxHold))
	defer cancel()
	poll := time.NewTicker(replicaPoll)
	defer poll.Stop()
	for frontend.RefusedForNow(err) {
		select {
		case <-ctx.Done():
			return err
		case <-poll.C:
		}
		if b.awaitReplicas(ctx) != nil {
			return err
		}
		again := b.syncOnce(ctx)
		if again != nil && ctx.Err() != nil {
			return err // the hold cut this one short: the reason is still the replicas'
		}
		err = again
	}
	return err
}
