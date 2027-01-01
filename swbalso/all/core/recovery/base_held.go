package recovery

import (
	"sync"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A rebuild sends the blocks that the replica lacks. The primary's
// SessionStart carries its history (epoch rows). The replica finds the last
// position up to which its log is the primary's log and its blocks were in
// place, and answers, for each chunk, whether its blocks are still at that
// position (frameBaseHeld). The primary sends the chunks that it wrote after
// their position, and those that are at none; the WAL lane brings what it
// writes from the base on, as in any rebuild.

// heldChunks is the replica's answer: what the store held when install began.
// shared is the position up to which its log is the primary's.
func heldChunks(store storage.LogicalStorage, install storage.InstallHandle, shared uint64) baseHeldPayload {
	recorder, recorded := store.(storage.LastWriteRecorder)
	holder, holds := install.(storage.ImageHolder)
	if !recorded || !holds {
		return baseHeldPayload{}
	}
	last, ok := recorder.LastWrites()
	if !ok || baseHeldHeader+8*len(last.LSN) > maxFramePayload {
		return baseHeldPayload{}
	}
	// A chunk with a later write is at no position: the write is not the
	// primary's, or its record goes with the install. So is every chunk over an
	// install that did not complete.
	image, whole := holder.HeldImage()
	at := min(image, shared)
	held := baseHeldPayload{ChunkBlocks: last.ChunkBlocks, At: last.LSN}
	for i, lsn := range last.LSN {
		if held.At[i] = at; !whole || lsn > at {
			held.At[i] = notHeld
		}
	}
	return held
}

// heldSoFar is what the replica holds while a session sends it the base. If
// the session breaks off, the next one goes on from there: a chunk is where it
// was, or at the base once all its blocks have arrived. Entries and base
// blocks of later writes may be in place too, or partly, but the primary has
// those writes in its own record of the chunk and sends it again. This holds
// for a primary with the same log, so within one epoch, and as long as the
// process runs: the blocks are synced only when an install completes.
type heldSoFar struct {
	epoch, base uint64 // of the session
	numBlocks   uint32

	mu         sync.Mutex
	held       baseHeldPayload
	from, next uint32 // the base blocks [from, next) arrived last, in a row
}

// goOnFrom takes over what a session that broke off has left.
func (h *heldSoFar) goOnFrom(broken *heldSoFar) {
	if broken == nil || broken.epoch != h.epoch {
		return
	}
	broken.mu.Lock()
	defer broken.mu.Unlock()
	copy(h.held.At, broken.held.At)
}

// arrived notes that base block lba is in place, or an entry of a later write.
func (h *heldSoFar) arrived(lba uint32) {
	if h == nil || h.held.ChunkBlocks == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if lba != h.next {
		h.from = lba
	}
	h.next = lba + 1
	size := h.held.ChunkBlocks
	if chunk := lba / size; h.from <= chunk*size && (h.next%size == 0 || h.next == h.numBlocks) {
		h.held.At[chunk] = h.base
	}
}

// blockRange is the blocks [from, to).
type blockRange struct{ from, to uint32 }

// missingBlocks is what the base lane sends: the chunks that the replica does
// not hold, or that the primary wrote after the position they are held at.
func missingBlocks(numBlocks uint32, held baseHeldPayload, last storage.LastWrites) (missing []blockRange, blocks uint32) {
	for from := uint64(0); from < uint64(numBlocks); {
		to, send := uint64(numBlocks), true
		if held.ChunkBlocks > 0 && last.ChunkBlocks > 0 {
			h, l := from/uint64(held.ChunkBlocks), from/uint64(last.ChunkBlocks)
			to = min(to, (h+1)*uint64(held.ChunkBlocks), (l+1)*uint64(last.ChunkBlocks))
			at := held.At[h]
			send = at == notHeld || last.LSN[l] > at
		}
		if send {
			if n := len(missing); n > 0 && missing[n-1].to == uint32(from) {
				missing[n-1].to = uint32(to)
			} else {
				missing = append(missing, blockRange{uint32(from), uint32(to)})
			}
			blocks += uint32(to - from)
		}
		from = to
	}
	return missing, blocks
}
