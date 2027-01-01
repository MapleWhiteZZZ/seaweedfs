package recovery

import (
	"context"
	"errors"
	"io"
	"math/rand"
	"net"
	"reflect"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// The base lane sends a block if the replica does not hold its chunk, or if
// the primary wrote its own chunk of it later than that; the chunks of the
// two need not be of one size.
func TestMissingBlocks(t *testing.T) {
	const none = notHeld
	for _, tc := range []struct {
		name string
		held baseHeldPayload
		last storage.LastWrites
		want []blockRange
	}{
		{"equal", baseHeldPayload{ChunkBlocks: 8, At: []uint64{5, 5, 5}}, storage.LastWrites{ChunkBlocks: 8, LSN: []uint64{5, 0, 3}}, nil},
		{"the primary wrote more", baseHeldPayload{ChunkBlocks: 8, At: []uint64{5, 5, 5}}, storage.LastWrites{ChunkBlocks: 8, LSN: []uint64{5, 6, 3}}, []blockRange{{8, 16}}},
		{"not held, though never written here", baseHeldPayload{ChunkBlocks: 8, At: []uint64{5, 5, none}}, storage.LastWrites{ChunkBlocks: 8, LSN: []uint64{0, 0, 0}}, []blockRange{{16, 20}}},
		{"neighbours go in one range", baseHeldPayload{ChunkBlocks: 8, At: []uint64{none, 5, 5}}, storage.LastWrites{ChunkBlocks: 8, LSN: []uint64{0, 6, 5}}, []blockRange{{0, 16}}},
		{"chunks of two sizes", baseHeldPayload{ChunkBlocks: 8, At: []uint64{5, 5, none}}, storage.LastWrites{ChunkBlocks: 4, LSN: []uint64{5, 6, 5, 5, 0}}, []blockRange{{4, 8}, {16, 20}}},
		{"the replica holds nothing", baseHeldPayload{}, storage.LastWrites{ChunkBlocks: 8, LSN: []uint64{0, 0, 0}}, []blockRange{{0, 20}}},
		{"the primary has no record", baseHeldPayload{ChunkBlocks: 8, At: []uint64{5, 5, 5}}, storage.LastWrites{}, []blockRange{{0, 20}}},
	} {
		got, blocks := missingBlocks(20, tc.held, tc.last)
		var n uint32
		for _, r := range got {
			n += r.to - r.from
		}
		if !reflect.DeepEqual(got, tc.want) || blocks != n {
			t.Errorf("%s: %v (%d blocks); want %v", tc.name, got, blocks, tc.want)
		}
	}
	rnd := rand.New(rand.NewSource(1))
	for range 200 { // the same rule, block by block
		n := uint32(1 + rnd.Intn(60))
		held := baseHeldPayload{ChunkBlocks: uint32(1 + rnd.Intn(9))}
		last := storage.LastWrites{ChunkBlocks: uint32(1 + rnd.Intn(9))}
		for i := uint32(0); i < n; i += held.ChunkBlocks {
			held.At = append(held.At, []uint64{notHeld, 3, 5}[rnd.Intn(3)])
		}
		for i := uint32(0); i < n; i += last.ChunkBlocks {
			last.LSN = append(last.LSN, uint64(rnd.Intn(8)))
		}
		sent := make([]bool, n)
		ranges, _ := missingBlocks(n, held, last)
		for _, r := range ranges {
			for i := r.from; i < r.to; i++ {
				sent[i] = true
			}
		}
		for i := range n {
			at := held.At[i/held.ChunkBlocks]
			if want := at == notHeld || last.LSN[i/last.ChunkBlocks] > at; sent[i] != want {
				t.Fatalf("block %d of %d sent %t; want %t (%+v, %+v)", i, n, sent[i], want, held, last)
			}
		}
	}
}

// A chunk is at the base once its blocks have arrived in a row from its first
// to its last; a primary with smaller chunks may send a part of one.
func TestAChunkIsAtTheBaseOnceItArrived(t *testing.T) {
	const at, base = 3, 7
	for _, tc := range []struct {
		name string
		runs []blockRange // of a volume of 20 blocks in chunks of 8
		want []uint64
	}{
		{"nothing", nil, []uint64{at, notHeld, at}},
		{"all, the last chunk is short", []blockRange{{0, 20}}, []uint64{base, base, base}},
		{"one that broke off a block early", []blockRange{{8, 15}}, []uint64{at, notHeld, at}},
		{"two that are not neighbours", []blockRange{{0, 8}, {16, 20}}, []uint64{base, notHeld, base}},
		{"the end of one only", []blockRange{{12, 16}}, []uint64{at, notHeld, at}},
		{"one with a gap", []blockRange{{8, 10}, {12, 16}}, []uint64{at, notHeld, at}},
		{"the end of one, and the next", []blockRange{{4, 16}}, []uint64{at, base, at}},
	} {
		h := &heldSoFar{epoch: 1, base: base, numBlocks: 20, held: baseHeldPayload{ChunkBlocks: 8, At: []uint64{at, notHeld, at}}}
		for _, r := range tc.runs {
			for lba := r.from; lba < r.to; lba++ {
				h.arrived(lba)
			}
		}
		for _, epoch := range []uint64{1, 2} { // what the next session answers
			next, want := &heldSoFar{epoch: epoch, held: baseHeldPayload{ChunkBlocks: 8, At: []uint64{notHeld, notHeld, notHeld}}}, tc.want
			if next.goOnFrom(h); epoch != 1 {
				want = []uint64{notHeld, notHeld, notHeld}
			}
			if !reflect.DeepEqual(next.held.At, want) {
				t.Errorf("%s: a session of epoch %d answers %v; want %v", tc.name, epoch, next.held.At, want)
			}
		}
	}
}

// A SessionStart that asks nothing is what a replica from before the question
// reads. An answer names every chunk of the volume or is refused.
func TestBaseHeldWire(t *testing.T) {
	start := sessionStartPayload{SessionID: 1, FromLSN: 2, TargetLSN: 3, NumBlocks: 20, Epoch: 4}
	if b := encodeSessionStart(start); len(b) != 36 {
		t.Errorf("a SessionStart without epoch rows has %d bytes; an older replica takes only 36", len(b))
	}
	for _, rows := range [][]byte{nil, {0, 0, 0, 0}} {
		start.EpochRows = rows
		if got, err := decodeSessionStart(encodeSessionStart(start)); err != nil || !reflect.DeepEqual(got, start) {
			t.Errorf("SessionStart %+v, %v; want %+v", got, err, start)
		}
	}
	held := baseHeldPayload{SessionID: 7, ChunkBlocks: 8, At: []uint64{5, notHeld, 0}}
	b := encodeBaseHeld(held)
	if got, err := decodeBaseHeld(b, 20); err != nil || !reflect.DeepEqual(got, held) {
		t.Errorf("baseHeld %+v, %v; want %+v", got, err, held)
	}
	if got, err := decodeBaseHeld(encodeBaseHeld(baseHeldPayload{SessionID: 7}), 20); err != nil || len(got.At) != 0 {
		t.Errorf("an answer that holds nothing: %+v, %v", got, err)
	}
	for what, bad := range map[string][]byte{"a chunk short": b[:len(b)-8], "a chunk over": append(b[:len(b):len(b)], b[:8]...), "half a position": b[:len(b)-4], "no chunk size": b[:4]} {
		if got, err := decodeBaseHeld(bad, 20); err == nil {
			t.Errorf("%s: taken as %+v", what, got)
		}
	}
}

// failingSink is a WAL lane that ends with err, or that runs until canceled.
type failingSink struct{ err error }

func (f failingSink) StartSession(uint64) error { return nil }
func (f failingSink) DrainBacklog(ctx context.Context) error {
	if f.err != nil {
		return f.err
	}
	<-ctx.Done()
	return ctx.Err()
}
func (failingSink) EndSession()                                       {}
func (failingSink) NotifyAppend(uint32, uint64, []byte) (bool, error) { return false, nil }

// While the base lane waits for the replica's answer, the session ends with
// whatever ends it: a replica that hangs up or answers nonsense, the WAL lane.
func TestTheWaitForTheReplicasAnswerEnds(t *testing.T) {
	lane := errors.New("the WAL lane failed")
	for _, tc := range []struct {
		name   string
		sink   failingSink
		answer func(net.Conn)
		check  func(error) bool
	}{
		{"the replica hangs up", failingSink{}, func(c net.Conn) { _ = c.Close() }, func(err error) bool { return errors.Is(err, io.EOF) }},
		{"an answer for another session", failingSink{}, func(c net.Conn) {
			_ = writeFrame(c, frameBaseHeld, encodeBaseHeld(baseHeldPayload{SessionID: 8}))
		}, func(err error) bool { f := AsFailure(err); return f != nil && f.Kind == FailureProtocol }},
		{"the WAL lane ends", failingSink{lane}, func(net.Conn) {}, func(err error) bool { return errors.Is(err, lane) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ours, theirs := net.Pipe()
			defer ours.Close()
			defer theirs.Close()
			coord := NewPeerShipCoordinator()
			if err := coord.StartSession("r1", 7, 0, 1); err != nil {
				t.Fatal(err)
			}
			s := NewSenderWithSink(storage.NewBlockStore(8, 4096), coord, ours, "r1", tc.sink)
			s.asksHeld, s.epochRows = true, func() []byte { return make([]byte, 4) }
			ended := make(chan error, 1)
			go func() { _, err := s.Run(t.Context(), 7, 0, 1); ended <- err }()
			if ft, _, err := readFrame(theirs); err != nil || ft != frameSessionStart {
				t.Fatalf("frame %d, %v; want the SessionStart", ft, err)
			}
			tc.answer(theirs)
			ctx, cancel := waits.Deadline(t, t.Context(), 5*time.Second)
			defer cancel()
			if err, waitErr := waits.Recv(ctx, "the end of the session", ended); waitErr != nil || !tc.check(err) {
				t.Fatalf("the session ended with %v (%v)", err, waitErr)
			}
		})
	}
}
