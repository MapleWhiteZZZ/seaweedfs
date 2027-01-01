package frontend

import (
	"context"
	"errors"
	"testing"
	"time"
)

// A host is sent away only when its writes and flushes were refused for the
// limit and none completed. A change of the replica set refuses some for a
// moment. The time runs from the first refusal, however long the volume was
// quiet before it.
func TestRefusalsAreTooManyWhenNothingHasCompletedForTheLimit(t *testing.T) {
	type end struct {
		ms               int // when the command ended
		refused, tooLong bool
	}
	for _, tc := range []struct {
		what string
		ends []end
	}{
		{"for a moment", []end{{0, true, false}, {1000, true, false}, {1999, true, false}}},
		{"for the limit", []end{{0, true, false}, {1000, true, false}, {2000, true, true}, {2100, true, true}}},
		{"after a quiet time", []end{{0, false, false}, {10000, true, false}, {11999, true, false}, {12000, true, true}}},
		{"twice for a moment", []end{{0, true, false}, {1000, false, false}, {2500, true, false}, {4499, true, false}, {4500, true, true}}},
	} {
		t.Run(tc.what, func(t *testing.T) {
			var r Refusals
			for i, e := range tc.ends {
				if got := r.note(time.Unix(1000, 0).Add(time.Duration(e.ms)*time.Millisecond), e.refused); got != e.tooLong {
					t.Fatalf("command %d: too long: %v, want %v", i, got, e.tooLong)
				}
			}
		})
	}
}

// flushBackend answers one Sync after the other with errs, and then with nil.
type flushBackend struct {
	Backend
	writeThrough bool
	errs         []error
	syncs        int
	budget       time.Duration
}

func (b *flushBackend) WriteThrough() bool { return b.writeThrough }
func (b *flushBackend) Sync(ctx context.Context) (err error) {
	if d, ok := ctx.Deadline(); ok {
		b.budget = time.Until(d)
	}
	b.syncs++
	if len(b.errs) > 0 {
		err, b.errs = b.errs[0], b.errs[1:]
	}
	return err
}

// A volume that writes through takes a host only when a flush gets through, in
// a bounded time. The many connections of a host need one flush.
func TestAVolumeThatWritesThroughTakesAHostWhenAFlushGetsThrough(t *testing.T) {
	ctx := context.Background()
	var r Refusals
	if b := (&flushBackend{errs: []error{ErrNotReady}}); r.Take(ctx, b) != nil || b.syncs != 0 {
		t.Fatalf("a volume with a write cache: %d flushes; want its host taken without one", b.syncs)
	}
	b := &flushBackend{writeThrough: true, errs: []error{ErrStalePrimary, ErrNotReady, ErrBackendBusy}}
	if err := r.Take(ctx, b); !errors.Is(err, ErrStalePrimary) || b.syncs != 1 {
		t.Fatalf("%d flushes, error %v; want one, and its %v", b.syncs, err, ErrStalePrimary)
	}
	if b.budget <= 0 || b.budget > refusedAtMost {
		t.Errorf("the flush has %v, want at most %v", b.budget, refusedAtMost)
	}
	for range 2 {
		if err := r.Take(ctx, b); err != nil {
			t.Fatal(err)
		}
	}
	if b.syncs != 4 {
		t.Errorf("%d flushes, want 4: the one of a replaced primary, two that are refused for now and the one that gets through, for both connections", b.syncs)
	}
	r.Note(true)
	if err := r.Take(ctx, b); err != nil || b.syncs != 5 {
		t.Errorf("after a refused write: %d flushes, error %v; want one more", b.syncs, err)
	}
}
