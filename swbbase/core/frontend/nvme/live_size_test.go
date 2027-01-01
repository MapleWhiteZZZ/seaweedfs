package nvme

import (
	"context"
	"encoding/binary"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
)

// A volume gets larger while a controller uses it: from then on Identify
// Namespace gives the new size, and its new blocks are written and read.
func TestAVolumeThatGetsLargerIsLargerForItsController(t *testing.T) {
	const blockSize = 4096
	blocks := uint64(8)
	cfg := HandlerConfig{
		Backend:    testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"}),
		BlockSize:  blockSize,
		VolumeSize: 8 * blockSize,
		SizeNow:    func() uint64 { return blocks * blockSize },
	}
	h := NewIOHandler(cfg)
	s := &Session{target: &Target{cfg: TargetConfig{VolumeID: "v1", Handler: cfg}}, handler: h}
	check := func(when string) {
		t.Helper()
		if got := binary.LittleEndian.Uint64(s.buildIdentifyNamespace(1)); got != blocks {
			t.Fatalf("%s: the namespace has %d blocks, want %d", when, got, blocks)
		}
		for lba, good := range map[uint64]bool{blocks - 1: true, blocks: false} {
			for _, cmd := range []IOCommand{{Opcode: ioWrite, NSID: 1, SLBA: lba, NLB: 1, Data: make([]byte, blockSize)}, {Opcode: ioRead, NSID: 1, SLBA: lba, NLB: 1}} {
				if r := h.Handle(context.Background(), cmd); (r.AsError() == nil) != good {
					t.Fatalf("%s: opcode %#x at block %d of %d: %+v", when, cmd.Opcode, lba, blocks, r)
				}
			}
		}
	}
	check("at first")
	blocks = 32
	check("after it got larger")
}
