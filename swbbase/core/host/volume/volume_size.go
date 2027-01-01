package volume

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// growRetry is the pause before a store that could not be made larger is tried
// again: the disk may have the room by then.
const growRetry = 10 * time.Second

// SizedStore is the open store of a volume that can get larger while it is
// served.
type SizedStore interface {
	BlockSize() int
	NumBlocks() uint32
	// ShowBlocks says how many of them the volume has.
	ShowBlocks(n uint32)
	// HurryGrow makes a grow, also one that is under way, not wait for prezero.
	HurryGrow(hurry bool)
}

// volumeSize is what the assignments say of the volume's size, and this
// replica's store. When a volume gets larger while it is served, its assignment
// names two sizes: the one that each replica makes its store, and the one that
// hosts see. The second follows when every store has it, so no host is shown a
// block that a replica cannot store. Without a store it only keeps the sizes.
type volumeSize struct {
	mu      sync.Mutex // guards what follows; no other lock is taken under it
	store   SizedStore
	grow    func(bytes uint64) error
	heard   bool   // there was an assignment: shown is the master's word, 0 too
	shown   uint64 // the highest AssignmentFact.size_bytes; 0: none
	want    uint64 // the last AssignmentFact.grow_to_bytes
	refused string // why the store does not have want

	told atomic.Uint64 // the size that hosts are told, in bytes (VolumeBytes)

	growing sync.Mutex    // held while the store grows
	changed chan struct{} // wakes runGrow: want, or the store, is new
}

// SetVolumeStore gives the host the store of a volume that can get larger while
// it is served, before anything is served from it. grow makes it at least bytes
// large. Without one the volume keeps its size, and the master is told none.
func (h *Host) SetVolumeStore(store SizedStore, grow func(bytes uint64) error) {
	z := &h.size
	z.mu.Lock()
	z.store, z.grow = store, grow
	z.showLocked()
	z.mu.Unlock()
	wake(z.changed)
}

// showLocked sets what hosts see: the size in the assignment, or that of the
// store when none says one. The store has it first: a rebuild that begins once a
// host can write to a new block has that block.
func (z *volumeSize) showLocked() {
	if z.store == nil {
		return
	}
	blockSize := uint64(z.store.BlockSize())
	bytes := z.shown
	if bytes == 0 {
		bytes = uint64(z.store.NumBlocks()) * blockSize
	} else {
		z.store.ShowBlocks(uint32(bytes / blockSize))
	}
	z.told.Store(bytes)
}

// VolumeBytes is the size of the volume for its hosts. A replica whose store is
// still smaller says it too. It serves no block, but a host with a path to each
// replica takes the size of its disk from every one of them.
func (h *Host) VolumeBytes() uint64 { return h.size.told.Load() }

// report is the size of the store, what hosts are told, and why the store does
// not have the size it was asked for: zeros without a store. Before the first
// assignment the served size is 0, not known: the store may have grown ahead of
// its volume in the process before this one. No host is served until then.
func (z *volumeSize) report() (store, served uint64, refused string) {
	z.mu.Lock()
	defer z.mu.Unlock()
	if z.store == nil {
		return 0, 0, ""
	}
	store = uint64(z.store.NumBlocks()) * uint64(z.store.BlockSize())
	if z.heard {
		served = z.told.Load()
	}
	if store < z.want {
		refused = z.refused
	}
	return store, served, refused
}

// noteVolumeSize takes the sizes of an assignment that is no older than any
// before it. What hosts see never goes down.
func (h *Host) noteVolumeSize(shown, want uint64) {
	z := &h.size
	z.mu.Lock()
	z.heard = true
	if shown == 0 { // the volume was never made larger
		z.mu.Unlock()
		return
	}
	larger := shown > z.shown
	if larger {
		z.shown = shown
		z.showLocked()
	}
	z.want = want
	z.mu.Unlock()
	wake(z.changed)
	if larger {
		wake(h.reportNow)
	}
}

// growStore makes the store at least bytes large. A store that has them is not
// waited for, whatever it grows to. With hurry, for a primary that is to take
// its role, a smaller one gets them without prezero (SizedStore.HurryGrow).
func (h *Host) growStore(bytes uint64, hurry bool) error {
	z := &h.size
	z.mu.Lock()
	store, grow := z.store, z.grow
	z.mu.Unlock()
	has := func() bool {
		return store == nil || uint64(store.NumBlocks())*uint64(store.BlockSize()) >= bytes
	}
	if has() {
		return nil
	}
	if hurry { // before the lock: the grow that holds it is to end
		store.HurryGrow(true)
		defer store.HurryGrow(false)
	}
	z.growing.Lock()
	defer z.growing.Unlock()
	if has() {
		return nil
	}
	if err := grow(bytes); err != nil {
		return err
	}
	wake(h.reportNow)
	return nil
}

// runGrow makes the store as large as the assignment says. A store that cannot
// be is reported with the reason, and tried again until it is or the assignment
// says something else.
func (h *Host) runGrow(ctx context.Context) {
	defer h.wg.Done()
	z, refused := &h.size, ""
	retry := time.NewTicker(growRetry)
	defer retry.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-z.changed:
		case <-retry.C:
			if refused == "" {
				continue
			}
		}
		z.mu.Lock()
		want := z.want
		z.mu.Unlock()
		before := refused
		refused = ""
		if err := h.growStore(want, false); err != nil {
			refused = err.Error()
		}
		if refused == before {
			continue
		}
		z.mu.Lock()
		z.refused = refused
		z.mu.Unlock()
		wake(h.reportNow)
		if before == "" {
			h.log.Printf("blockvolume: the store of volume %s cannot get %d bytes: %s (tried again every %s)", h.cfg.VolumeID, want, refused, growRetry)
		}
	}
}

// wake makes the loop that reads ch run once more. It never blocks.
func wake(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}
