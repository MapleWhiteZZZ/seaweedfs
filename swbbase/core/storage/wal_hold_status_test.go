package storage

import "testing"

// The status tells how full the log is and takes no lock for it: a write and
// the flusher leave there what they have seen.
func TestTheStatusTellsHowFullTheLogIs(t *testing.T) {
	s, _ := newMappedCheckpointStoreV3(t)
	inUse := func() uint64 {
		_, floor, _ := s.v3.pub.walSnapshotV3()
		return s.v3.w.logicalHeadV3() - floor
	}
	writeSynced(t, s, 0, 4)
	before := inUse()
	writeSynced(t, s, 5, 5)
	if st := s.WALHoldStatus(); before == 0 || st.UsedBytes != before || st.SizeBytes != v3TestWAL {
		t.Errorf("after a write that found %d bytes in use: %d of %d", before, st.UsedBytes, st.SizeBytes)
	}
	for lba := uint32(6); lba < 8; lba++ { // the second checkpoint frees what the first has covered
		if err := s.flusher.flushOnce(); err != nil {
			t.Fatal(err)
		}
		writeSynced(t, s, lba, lba)
	}
	after := inUse()
	if err := s.flusher.cycle(); err != nil {
		t.Fatal(err)
	}
	if st := s.WALHoldStatus(); after >= before || st.UsedBytes != after {
		t.Errorf("after the flusher left %d of %d bytes in use: %d", after, before, st.UsedBytes)
	}
}
