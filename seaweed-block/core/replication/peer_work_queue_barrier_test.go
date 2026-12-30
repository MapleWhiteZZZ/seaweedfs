package replication

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/transport"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// queuedBehind queues jobs behind a write that is held on the wire, lets it go,
// and returns what the peer then sees and the answer of each barrier, by its
// place in jobs. "W3" is the write at lsn 3, "B3" a barrier with that target, "X"
// an exchange and "L" a learned store. A write in shipped is given to shipping
// when it is on the wire.
func queuedBehind(t *testing.T, jobs string, barrierErr error, shipping func(q *peerWorkQueue, lsn uint64)) (seen string, answers map[string]peerWorkResult) {
	t.Helper()
	ctx, cancel := waits.Deadline(t, context.Background(), 10*time.Second)
	defer cancel()
	var order []string // by the worker alone, read after it is done
	held, release := make(chan struct{}), make(chan struct{})
	var q *peerWorkQueue
	q = newPeerWorkQueueWithOps("r2", 32, peerWorkQueueOps{
		ship: func(_ context.Context, w LocalWrite) (bool, error) {
			if w.LSN == 0 {
				close(held)
				<-release
				return true, nil
			}
			order = append(order, fmt.Sprintf("W%d", w.LSN))
			if shipping != nil {
				shipping(q, w.LSN)
			}
			return true, nil
		},
		barrier: func(_ context.Context, target uint64) (uint64, error) {
			order = append(order, fmt.Sprintf("B%d", target))
			return target, barrierErr
		},
		learnStore: func() bool { order = append(order, "L"); return true },
	})
	if _, err := q.enqueueWrite(ctx, LocalWrite{}, nil); err != nil {
		t.Fatal(err)
	}
	if err := waits.Closed(ctx, "the first write is on the wire", held); err != nil {
		t.Fatal(err)
	}
	results := map[string]chan peerWorkResult{}
	for i, job := range strings.Fields(jobs) {
		var lsn uint64
		_, _ = fmt.Sscanf(job[1:], "%d", &lsn)
		var err error
		switch job[0] {
		case 'W':
			_, err = q.enqueueWrite(ctx, LocalWrite{LSN: lsn}, nil)
		case 'B':
			c := make(chan peerWorkResult, 1)
			results[fmt.Sprintf("%d:%s", i, job)] = c
			_, err = q.enqueueBarrier(lsn, c)
		case 'L':
			if !q.tryLearnStore(nil) {
				err = errors.New("no room")
			}
		case 'X':
			q.mu.Lock() // exchange waits for its answer
			q.sent++
			q.jobs <- peerWork{kind: peerWorkExchange, ctx: ctx, exchange: func(context.Context) (transport.BarrierAck, error) {
				order = append(order, "X")
				return transport.BarrierAck{}, nil
			}}
			q.mu.Unlock()
		}
		if err != nil {
			t.Fatalf("%s: %v", job, err)
		}
	}
	close(release)
	answers = map[string]peerWorkResult{}
	for name, c := range results {
		r, err := waits.Recv(ctx, "the answer of "+name, c)
		if err != nil {
			t.Fatal(err)
		}
		answers[name] = r
	}
	// Behind them all.
	if _, err := q.exchange(ctx, func(context.Context) (transport.BarrierAck, error) { return transport.BarrierAck{}, nil }); err != nil && !errors.Is(err, ErrPeerQueueClosed) {
		t.Fatal(err)
	}
	q.closeAndWait()
	return strings.Join(order, " "), answers
}

// Callers that sync at the same time wait for one barrier of a peer, not for one
// each. No barrier is sent before a write that it covers, and a job of another
// kind keeps its place.
func TestBarriersThatWaitForAPeerShareOne(t *testing.T) {
	for _, c := range []struct{ name, jobs, want string }{
		{"each after a write of its own", "W1 B1 W2 B2 W3 B3", "W1 W2 W3 B3"},
		{"the highest target is not the last", "W1 W2 B2 B1", "W1 W2 B2"},
		{"a write behind the last barrier is not waited for", "W1 B1 B1 W2 W3", "W1 B1 W2 W3"},
		{"one barrier", "W1 B1 W2", "W1 B1 W2"},
		{"an exchange between them", "W1 B1 W2 X W3 B3", "W1 W2 B1 X W3 B3"},
		{"a store to learn between them", "W1 B1 L W2 B2 B2", "W1 B1 L W2 B2"},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, answers := queuedBehind(t, c.jobs, nil, nil)
			if got != c.want {
				t.Fatalf("the peer saw %q, want %q", got, c.want)
			}
			for name, r := range answers {
				var target uint64
				_, _ = fmt.Sscanf(name[strings.Index(name, "B")+1:], "%d", &target)
				if r.err != nil || r.peerID != "r2" || r.ackLSN < target {
					t.Errorf("the answer of %s: %+v", name, r)
				}
			}
		})
	}
}

// A run of barriers takes only what was in the queue when it began: the callers
// that go on writing do not put its answer off.
func TestBarriersThatComeLaterWaitForTheNext(t *testing.T) {
	got, _ := queuedBehind(t, "W1 B1 W2 B2", nil, func(q *peerWorkQueue, lsn uint64) {
		if lsn == 2 {
			_, err := q.enqueueWrite(context.Background(), LocalWrite{LSN: 3}, nil)
			if err == nil {
				_, err = q.enqueueBarrier(3, nil)
			}
			if err != nil {
				t.Error(err)
			}
		}
	})
	if want := "W1 W2 B2 W3 B3"; got != want {
		t.Fatalf("the peer saw %q, want %q", got, want)
	}
}

func TestAFailedBarrierFailsAllThatShareIt(t *testing.T) {
	broken := errors.New("the peer is gone")
	got, answers := queuedBehind(t, "W1 B1 W2 B2 B2", broken, nil)
	if got != "W1 W2 B2" || len(answers) != 3 {
		t.Fatalf("the peer saw %q, %d answers", got, len(answers))
	}
	for name, r := range answers {
		if !errors.Is(r.err, broken) {
			t.Errorf("the answer of %s: %+v", name, r)
		}
	}
}

// A queue that closes while a run ships its writes sends no barrier any more, and
// answers all that it has taken.
func TestAQueueThatClosesAnswersTheBarriersItHasTaken(t *testing.T) {
	got, answers := queuedBehind(t, "W1 B1 W2 B2 X", nil, func(q *peerWorkQueue, lsn uint64) {
		if lsn == 2 {
			go q.closeAndWait()
			<-q.ctx.Done()
		}
	})
	if got != "W1 W2" || len(answers) != 2 {
		t.Fatalf("the peer saw %q, %d answers", got, len(answers))
	}
	for name, r := range answers {
		if !errors.Is(r.err, ErrPeerQueueClosed) {
			t.Errorf("the answer of %s: %+v", name, r)
		}
	}
}
