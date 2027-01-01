package iscsi_test

import (
	"context"
	"encoding/binary"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/iscsi"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
)

// A volume gets larger while a session uses it: from then on both capacity
// commands give the new size, and its new blocks are written and read.
func TestAVolumeThatGetsLargerIsLargerForItsSession(t *testing.T) {
	const blockSize = 4096
	blocks := uint64(8)
	h := iscsi.NewSCSIHandler(iscsi.HandlerConfig{
		Backend:    testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"}),
		BlockSize:  blockSize,
		VolumeSize: 8 * blockSize,
		SizeNow:    func() uint64 { return blocks * blockSize },
	})
	do := func(op, action byte, lba uint64, n uint32, data []byte) iscsi.SCSIResult {
		cdb := [16]byte{op, action}
		binary.BigEndian.PutUint64(cdb[2:10], lba)
		binary.BigEndian.PutUint32(cdb[10:14], n)
		return h.HandleCommand(context.Background(), cdb, data)
	}
	check := func(when string) {
		t.Helper()
		if r := do(iscsi.ScsiReadCapacity10, 0, 0, 0, nil); r.AsError() != nil || uint64(binary.BigEndian.Uint32(r.Data)) != blocks-1 {
			t.Fatalf("%s: READ CAPACITY(10) %+v, want the last block %d", when, r, blocks-1)
		}
		if r := do(iscsi.ScsiServiceActionIn16, iscsi.SaiReadCapacity16, 0, 32, nil); r.AsError() != nil || binary.BigEndian.Uint64(r.Data) != blocks-1 {
			t.Fatalf("%s: READ CAPACITY(16) %+v, want the last block %d", when, r, blocks-1)
		}
		for lba, good := range map[uint64]bool{blocks - 1: true, blocks: false} {
			if r := do(iscsi.ScsiWrite16, 0, lba, 1, make([]byte, blockSize)); (r.AsError() == nil) != good {
				t.Fatalf("%s: a write of block %d of %d: %+v", when, lba, blocks, r)
			}
			if r := do(iscsi.ScsiRead16, 0, lba, 1, nil); (r.AsError() == nil) != good {
				t.Fatalf("%s: a read of block %d of %d: %+v", when, lba, blocks, r)
			}
		}
	}
	check("at first")
	blocks = 32
	check("after it got larger")
}
