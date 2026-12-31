package recovery

import (
	"bytes"
	"context"
	"net"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// The stores of a volume grow one at a time, and the volume when all have. A
// rebuild meanwhile is of the volume's blocks, whichever store is larger. The
// two sides must agree on their number: a replica whose store is still smaller
// than the volume, or that does not know the volume's size yet, refuses before
// anything is written to it.
func TestARebuildIsOfTheVolumesBlocks(t *testing.T) {
	const small, large, blockSize = 64, 104, 4096
	type side struct{ store, volume uint32 } // volume 0: nobody said
	for _, c := range []struct {
		name             string
		primary, replica side
		refused          bool
	}{
		{"nothing has grown", side{small, 0}, side{small, 0}, false},
		{"the replica has grown", side{small, small}, side{large, small}, false},
		{"the primary has grown", side{large, small}, side{small, small}, false},
		{"both have, the volume has not", side{large, small}, side{large, small}, false},
		{"the volume has grown", side{large, large}, side{large, large}, false},
		{"the volume has grown, the replica has not", side{large, large}, side{small, large}, true},
		{"the replica does not know the size", side{small, small}, side{large, 0}, true},
		{"the replica has an older size", side{large, large}, side{large, small}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			open := func(name string, s side) *storage.WALStore {
				ws, err := storage.CreateWALStore(filepath.Join(t.TempDir(), name), s.store, blockSize)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { ws.Close() })
				if s.volume != 0 {
					ws.ShowBlocks(s.volume)
				}
				return ws
			}
			primary, replica := open("primary", c.primary), open("replica", c.replica)
			// Nothing here holds the primary's checkpoint for the session: a
			// background one could pass what the replica has acknowledged.
			primary.DisableAutoFlushForRecoveryTest()
			blocks := primary.VolumeBlocks()
			for lba := uint32(0); lba < blocks; lba += 3 {
				if _, err := primary.Write(lba, formulaPayload(lba, 0xA0, blockSize)); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := primary.Sync(); err != nil {
				t.Fatal(err)
			}
			_, _, head := primary.Boundaries()

			pc, rc := net.Pipe()
			t.Cleanup(func() { pc.Close(); rc.Close() })
			coord := NewPeerShipCoordinator()
			if err := coord.StartSessionLegacyBand("r1", 7, 0, head); err != nil {
				t.Fatal(err)
			}
			received := make(chan error, 1)
			go func() {
				_, err := NewReceiver(replica, rc).Run()
				rc.Close() // as the listener does when a session ends
				received <- err
			}()
			_, sent := NewSenderWithBacklogRelay(primary, coord, pc, "r1").Run(context.Background(), 7, 0, head)
			if sent != nil {
				pc.Close() // as its caller does, so that the receiver ends too
			}
			err := <-received
			if c.refused {
				if sent == nil || err == nil || !strings.Contains(err.Error(), "numBlocks mismatch") {
					t.Fatalf("sender: %v, receiver: %v; the replica must refuse the rebuild", sent, err)
				}
				// Nothing began: a store that installs a base refuses an ordinary entry.
				if err := replica.ApplyEntry(0, formulaPayload(0, 0xA0, blockSize), 1); err != nil {
					t.Fatalf("an entry after the refused rebuild: %v", err)
				}
				return
			}
			if sent != nil || err != nil {
				t.Fatalf("sender: %v, receiver: %v", sent, err)
			}
			for lba := uint32(0); lba < replica.NumBlocks(); lba++ {
				want := make([]byte, blockSize)
				if lba < blocks {
					if want, err = primary.Read(lba); err != nil {
						t.Fatal(err)
					}
				}
				if got, err := replica.Read(lba); err != nil || !bytes.Equal(got, want) {
					t.Fatalf("block %d (%v) is not as on the primary", lba, err)
				}
			}
		})
	}
}
