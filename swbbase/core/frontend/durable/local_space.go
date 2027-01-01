package durable

import (
	"fmt"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// LocalSpace is the room on the local disk of a volume, in bytes.
type LocalSpace struct {
	Free   int64 // on the file system of the durable root
	Size   int64 // of that file system
	Growth int64 // what the volume's store can still take of it: it is sparse until each block was written
}

// LocalSpace asks the file system, which may not answer while its disk hangs.
func (p *DurableProvider) LocalSpace(volumeID string) (LocalSpace, error) {
	store := p.LogicalStorage(volumeID)
	if store == nil {
		return LocalSpace{}, fmt.Errorf("%w: %s", ErrVolumeNotOpen, volumeID)
	}
	free, size, err := fileSystemSpace(p.cfg.StorageRoot)
	if err != nil {
		return LocalSpace{}, err
	}
	// As warnLowHeadroom has it: the store's allocation includes its WAL.
	data := max(allocatedBytes(p.volumePath(volumeID))-storage.DefaultWALBytes, 0)
	growth := max(int64(store.NumBlocks())*int64(store.BlockSize())-data, 0)
	return LocalSpace{Free: free, Size: size, Growth: growth}, nil
}
