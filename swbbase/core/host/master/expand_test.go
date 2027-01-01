package master

import (
	"context"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/seaweedfs/seaweed-block/core/geometry"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/lifecycleclient"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// The volume of the tests has 1 MiB (ensureProductVolume) and grows to 3.
const smallBytes, largeBytes = uint64(1 << 20), uint64(3 << 20)

// growRig is a master with an RF3 volume on r1. The test says what each of its
// replicas reports, and reads the assignments that they get. A replica that
// does not report is away.
type growRig struct {
	*testing.T
	ctx   context.Context
	h     *Host
	obs   control.ObservationServiceClient
	cli   control.LifecycleServiceClient
	facts chan *control.AssignmentFact
}

func newGrowRig(t *testing.T) *growRig {
	t.Helper()
	h := newBootGraceMaster(t, Config{}) // the reports of its setup are over
	t.Cleanup(func() { closeTestMaster(t, h) })
	conn, err := grpc.NewClient(h.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	ctx, cancel := waits.Deadline(t, context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	r := &growRig{T: t, ctx: ctx, h: h, obs: control.NewObservationServiceClient(conn), cli: control.NewLifecycleServiceClient(conn), facts: make(chan *control.AssignmentFact, 64)}
	stream, err := control.NewAssignmentServiceClient(conn).SubscribeAssignments(ctx, &control.SubscribeRequest{VolumeId: "vol-rf3", ReplicaId: "r2", ServerId: "node-b"})
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		defer close(r.facts)
		for {
			fact, err := stream.Recv()
			if err != nil {
				return
			}
			r.facts <- fact
		}
	}()
	return r
}

// report is a heartbeat of replica id: the size of its store, what it shows to
// hosts, and why its store did not grow. It stays fresh through the test.
func (r *growRig) report(id string, store, shown uint64, refused string) {
	r.Helper()
	n := id[1:]
	_, err := r.obs.ReportHeartbeat(r.ctx, &control.HeartbeatReport{ReadsLevel: 1, ServerId: "node-" + string('a'+n[0]-'1'), SentAt: timestamppb.New(time.Now().Add(time.Hour)), Reachable: true, Eligible: true,
		Slots: []*control.HeartbeatSlot{{VolumeId: "vol-rf3", ReplicaId: id, DataAddr: "127.0.0.1:19" + n + "01", CtrlAddr: "127.0.0.1:19" + n + "02", Incarnation: id + "-a", Reachable: true, ReadyForPrimary: true, Eligible: true, EvidenceScore: 10,
			StoreBytes: store, ServedBytes: shown, GrowRefused: refused}}})
	if err != nil {
		r.Fatal(err)
	}
}

func (r *growRig) reportAll(store, shown uint64) {
	r.Helper()
	for _, id := range []string{"r1", "r2", "r3"} {
		r.report(id, store, shown, "")
	}
}

type expandAnswer struct {
	size uint64
	err  error
}

// expand calls ExpandVolume, and gives up after wait.
func (r *growRig) expand(size uint64, wait time.Duration) <-chan expandAnswer {
	out := make(chan expandAnswer, 1)
	go func() {
		ctx, cancel := context.WithTimeout(r.ctx, wait)
		defer cancel()
		res, err := r.cli.ExpandVolume(ctx, &control.ExpandVolumeRequest{VolumeId: "vol-rf3", SizeBytes: size})
		out <- expandAnswer{res.GetSizeBytes(), err}
	}()
	return out
}

func (r *growRig) answered(what string, out <-chan expandAnswer) expandAnswer {
	r.Helper()
	got, err := waits.Recv(r.ctx, what, out)
	if err != nil {
		r.Fatal(err)
	}
	return got
}

// waitFact reads the assignments until one names these sizes.
func (r *growRig) waitFact(shown, store uint64) {
	r.Helper()
	for {
		fact, err := waits.Recv(r.ctx, "an assignment with the sizes", r.facts)
		if err != nil {
			r.Fatal(err)
		}
		if fact.GetSizeBytes() == shown && fact.GetGrowToBytes() == store {
			return
		}
	}
}

func (r *growRig) record() lifecycle.VolumeRecord {
	r.Helper()
	rec, ok := r.h.Lifecycle().Volumes.GetVolume("vol-rf3")
	if !ok {
		r.Fatal("the volume has no record")
	}
	return rec
}

// notYet: for a while neither the record nor the call says that the volume is
// larger.
func (r *growRig) notYet(what string, out <-chan expandAnswer) {
	r.Helper()
	if err := waits.Absent(r.ctx, what, 3*expandPoll, func() bool { return r.record().SizeBytes() != smallBytes || len(out) != 0 }); err != nil {
		r.Fatal(err)
	}
}

// Hosts are shown the new size when every replica's store has it, not before,
// and the call is answered when every replica shows it: a host may have a path
// to each.
func TestAVolumeIsLargerOnceEveryStoreIs(t *testing.T) {
	r := newGrowRig(t)
	r.waitFact(0, 0) // a volume that never grew: its size is that of its stores
	r.reportAll(smallBytes, smallBytes)
	out := r.expand(largeBytes, 20*time.Second)
	r.waitFact(smallBytes, largeBytes)
	r.report("r1", largeBytes, smallBytes, "")
	r.report("r2", largeBytes, smallBytes, "")
	r.notYet("a volume with a smaller store is larger", out)
	r.report("r3", largeBytes, smallBytes, "")
	r.waitFact(largeBytes, largeBytes)
	for _, shows := range []string{"r2", "r3", "r1"} { // the primary last
		if err := waits.Absent(r.ctx, "an answer before "+shows+" shows the size", 3*expandPoll, func() bool { return len(out) != 0 }); err != nil {
			t.Fatal(err)
		}
		r.report(shows, largeBytes, largeBytes, "")
	}
	if got := r.answered("the answer", out); got.err != nil || got.size != largeBytes {
		t.Fatalf("%d bytes, %v; want %d", got.size, got.err, largeBytes)
	}
	if rec := r.record(); rec.SizeBytes() != largeBytes || rec.StoreBytes() != largeBytes || rec.Spec.SizeBytes != smallBytes {
		t.Fatalf("the record: %+v", rec)
	}
	// A repeated call, and one for less, find it so.
	for _, size := range []uint64{largeBytes, smallBytes, smallBytes + 4096} {
		if got := r.answered("a repeated call", r.expand(size, 20*time.Second)); got.err != nil || got.size != largeBytes {
			t.Fatalf("expand to %d of a volume that has %d: %d, %v", size, largeBytes, got.size, got.err)
		}
	}
	if rec, err := r.cli.GetVolume(r.ctx, &control.GetLifecycleVolumeRequest{VolumeId: "vol-rf3"}); err != nil || rec.GetSizeBytes() != largeBytes {
		t.Fatalf("GetVolume: %d bytes, %v; want %d", rec.GetSizeBytes(), err, largeBytes)
	}
}

// A replica that cannot grow keeps the volume at its size, and the answer has
// its reason. The next call goes on from there.
func TestAReplicaThatCannotGrowKeepsTheSize(t *testing.T) {
	r := newGrowRig(t)
	r.reportAll(smallBytes, smallBytes)
	out := r.expand(largeBytes, 2*time.Second)
	r.waitFact(smallBytes, largeBytes)
	r.report("r1", largeBytes, smallBytes, "")
	r.report("r2", largeBytes, smallBytes, "")
	r.report("r3", smallBytes, smallBytes, "no room on its disk")
	got := r.answered("the refusal", out)
	if status.Code(got.err) != codes.FailedPrecondition || !strings.Contains(got.err.Error(), "replica r3 has 1048576 (no room on its disk)") {
		t.Fatalf("%v; want FailedPrecondition with the replica and its reason", got.err)
	}
	if rec := r.record(); rec.SizeBytes() != smallBytes || rec.StoreBytes() != largeBytes {
		t.Fatalf("the record: %+v", rec)
	}
	r.reportAll(largeBytes, smallBytes)
	out = r.expand(largeBytes, 20*time.Second)
	r.waitFact(largeBytes, largeBytes)
	r.reportAll(largeBytes, largeBytes)
	if got := r.answered("the next call", out); got.err != nil || got.size != largeBytes {
		t.Fatalf("%d bytes, %v; want %d", got.size, got.err, largeBytes)
	}
}

// A replica that is away is not waited for. With its small store it cannot
// become the primary when it is back, until it has grown too.
func TestAReplicaThatWasAwayIsNoPrimaryUntilItHasGrown(t *testing.T) {
	r := newGrowRig(t)
	r.report("r1", smallBytes, smallBytes, "")
	r.report("r2", smallBytes, smallBytes, "")
	out := r.expand(largeBytes, 20*time.Second)
	r.waitFact(smallBytes, largeBytes)
	r.report("r2", largeBytes, smallBytes, "")
	r.notYet("a volume whose primary has a smaller store is larger", out)
	r.report("r1", largeBytes, smallBytes, "")
	r.waitFact(largeBytes, largeBytes)
	r.report("r1", largeBytes, largeBytes, "")
	if err := waits.Absent(r.ctx, "an answer before r2 shows the size", 3*expandPoll, func() bool { return len(out) != 0 }); err != nil {
		t.Fatal(err)
	}
	r.report("r2", largeBytes, largeBytes, "")
	if got := r.answered("the answer", out); got.err != nil {
		t.Fatal(got.err)
	}
	for _, c := range []struct {
		store    uint64
		eligible bool
	}{{smallBytes, false}, {0, true}, {largeBytes, true}} { // 0: a release that does not say
		r.report("r3", c.store, c.store, "")
		fact, ok := r.h.obs.Store().SlotFact("vol-rf3", "r3")
		if !ok || fact.Eligible != c.eligible || (fact.UnhealthyReason == unhealthySmallStore) == c.eligible {
			t.Fatalf("r3 with a store of %d bytes: %+v, %v; want eligible=%v", c.store, fact, ok, c.eligible)
		}
	}
}

// A size that is in the record is not yet one that hosts see: a call for it
// does not succeed while the primary says no size.
func TestARecordedSizeIsNotAnsweredWithoutThePrimary(t *testing.T) {
	r := newGrowRig(t)
	r.reportAll(smallBytes, smallBytes)
	out := r.expand(largeBytes, 20*time.Second)
	r.waitFact(smallBytes, largeBytes)
	r.reportAll(largeBytes, smallBytes)
	r.waitFact(largeBytes, largeBytes)
	r.reportAll(largeBytes, largeBytes)
	if got := r.answered("the answer", out); got.err != nil || got.size != largeBytes {
		t.Fatalf("%d bytes, %v; want %d", got.size, got.err, largeBytes)
	}
	r.report("r1", 0, 0, "") // it has just started again
	got := r.answered("the refusal", r.expand(largeBytes, 2*time.Second))
	if status.Code(got.err) != codes.Unavailable || !strings.Contains(got.err.Error(), "its primary does not show it to hosts yet") {
		t.Fatalf("%d bytes, %v; want Unavailable for the primary", got.size, got.err)
	}
}

// A replica that has just started has its store and, until its first
// assignment, no served size. That is not a smaller volume: a new size waits
// for the replica to say one, and a size that the volume has does not wait for
// it to come back.
func TestNoServedSizeIsNotASmallerVolume(t *testing.T) {
	r := newGrowRig(t)
	r.reportAll(smallBytes, smallBytes)
	r.report("r1", smallBytes, 0, "")
	if got := r.answered("the refusal", r.expand(largeBytes, 2*time.Second)); status.Code(got.err) != codes.FailedPrecondition {
		t.Fatalf("%d bytes, %v; want FailedPrecondition before the primary has its assignment", got.size, got.err)
	}
	if rec := r.record(); rec.SizeBytes() != smallBytes || rec.StoreBytes() != smallBytes {
		t.Fatalf("the record: %+v", rec)
	}
	r.report("r1", smallBytes, smallBytes, "")
	out := r.expand(largeBytes, 20*time.Second)
	r.waitFact(smallBytes, largeBytes)
	r.report("r3", largeBytes, 0, "") // started again while it grew
	r.report("r1", largeBytes, smallBytes, "")
	r.report("r2", largeBytes, smallBytes, "")
	r.waitFact(largeBytes, largeBytes)
	r.report("r1", largeBytes, largeBytes, "")
	r.report("r2", largeBytes, largeBytes, "")
	if got := r.answered("the answer without a served size of r3", out); got.err != nil || got.size != largeBytes {
		t.Fatalf("%d bytes, %v; want %d", got.size, got.err, largeBytes)
	}
}

// One replica of three is no majority: with two away the volume stays as it is.
func TestAVolumeDoesNotGrowOnAMinority(t *testing.T) {
	r := newGrowRig(t)
	r.report("r1", smallBytes, smallBytes, "")
	out := r.expand(largeBytes, 2*time.Second)
	r.waitFact(smallBytes, largeBytes)
	r.report("r1", largeBytes, smallBytes, "")
	if got := r.answered("the refusal", out); status.Code(got.err) != codes.Unavailable || !strings.Contains(got.err.Error(), "1 of its 3 replicas report, 2 are needed") {
		t.Fatalf("%v; want Unavailable with the count", got.err)
	}
	if rec := r.record(); rec.SizeBytes() != smallBytes {
		t.Fatalf("the record: %+v", rec)
	}
}

// A volume that was started with more blocks than it was created with is larger
// than its record. Its hosts see no less of it while it grows further. Once the
// master has its size, a report does not change it: a primary that has just
// started shows all of its store until its assignment comes.
func TestAnExpansionTakesNothingFromTheHosts(t *testing.T) {
	const started = smallBytes + 1<<19
	r := newGrowRig(t)
	r.reportAll(started, started)
	first := r.expand(largeBytes, 2*time.Second)
	r.waitFact(started, largeBytes)
	r.report("r1", largeBytes, largeBytes, "")
	if got := r.answered("the refusal", first); status.Code(got.err) != codes.Unavailable {
		t.Fatalf("with two smaller stores: %v; want Unavailable", got.err)
	}
	second := r.expand(2*largeBytes, 2*time.Second)
	r.waitFact(started, 2*largeBytes)
	if got := r.answered("the refusal", second); status.Code(got.err) != codes.Unavailable {
		t.Fatalf("with smaller stores: %v; want Unavailable", got.err)
	}
	if rec := r.record(); rec.SizeBytes() != started {
		t.Fatalf("the record: %+v; want %d bytes", rec, started)
	}
}

// The call of the latest size wins; one that waits for another says so.
func TestAnExpansionEndsWhenAnotherSizeIsAskedFor(t *testing.T) {
	r := newGrowRig(t)
	r.reportAll(smallBytes, smallBytes)
	first := r.expand(largeBytes, 20*time.Second)
	r.waitFact(smallBytes, largeBytes)
	second := r.expand(2*largeBytes, 20*time.Second)
	if got := r.answered("the first call", first); status.Code(got.err) != codes.Aborted {
		t.Fatalf("the first call: %v; want Aborted", got.err)
	}
	r.reportAll(2*largeBytes, smallBytes)
	r.waitFact(2*largeBytes, 2*largeBytes)
	r.reportAll(2*largeBytes, 2*largeBytes)
	if got := r.answered("the second call", second); got.err != nil || got.size != 2*largeBytes {
		t.Fatalf("the second call: %d bytes, %v", got.size, got.err)
	}
}

// What cannot grow is refused before anything is recorded or asked for.
func TestAnExpansionThatIsRefusedRecordsNothing(t *testing.T) {
	r := newGrowRig(t)
	call := func(volume string, size uint64) error {
		_, err := r.cli.ExpandVolume(r.ctx, &control.ExpandVolumeRequest{VolumeId: volume, SizeBytes: size})
		return err
	}
	r.report("r1", smallBytes, smallBytes, "")
	r.report("r2", smallBytes, smallBytes, "")
	r.report("r3", 0, 0, "")
	if err := call("vol-rf3", largeBytes); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "replica r3 of vol-rf3 does not report the size of its store") {
		t.Fatalf("with a replica of an older release: %v", err)
	}
	r.report("r3", smallBytes, smallBytes, "")
	ensureProductVolume(t, r.h, "no-primary", 3)
	if _, err := testCreateReadyVolume(r.h.Lifecycle().Volumes, lifecycle.VolumeSpec{VolumeID: "chunked", SizeBytes: smallBytes, ReplicationFactor: 1}); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name, volume string
		size         uint64
		code         codes.Code
	}{
		{"no volume id", "", largeBytes, codes.InvalidArgument},
		{"no size", "vol-rf3", 0, codes.InvalidArgument},
		{"half a block", "vol-rf3", largeBytes + 512, codes.InvalidArgument},
		{"an unknown volume", "nope", largeBytes, codes.NotFound},
		{"above the largest volume", "vol-rf3", geometry.MaxNewVolumeBytes + 4096, codes.OutOfRange},
		{"a volume without a primary", "no-primary", largeBytes, codes.Unavailable},
		{"a volume with a chunk layer", "chunked", largeBytes, codes.FailedPrecondition},
	} {
		if err := call(c.volume, c.size); status.Code(err) != c.code {
			t.Errorf("%s: %v; want %s", c.name, err, c.code)
		}
	}
	for _, id := range []string{"vol-rf3", "no-primary", "chunked"} {
		if rec, _ := r.h.Lifecycle().Volumes.GetVolume(id); rec.GrowToBytes != 0 || rec.GrownBytes != 0 {
			t.Errorf("%s has a record of a refused expansion: %+v", id, rec)
		}
	}
}

// The largest size follows the cluster's format level, as for a new volume.
func TestAnExpansionAboveTheLegacyBoundNeedsTheFormatLevel(t *testing.T) {
	m, conn := sizeLevelMaster(t, true)
	ensureProductVolume(t, m, "v", 3)
	ctx, cancel := waits.Deadline(t, context.Background(), 10*time.Second)
	defer cancel()
	_, err := control.NewLifecycleServiceClient(conn).ExpandVolume(ctx, &control.ExpandVolumeRequest{VolumeId: "v", SizeBytes: geometry.MaxLegacyFormatVolumeBytes + 4096})
	if status.Code(err) != codes.FailedPrecondition || reasonOf(err) != lifecycleclient.ReasonSizeRequiresFormatLevel1 {
		t.Fatalf("%v (reason %q); want FailedPrecondition %s", err, reasonOf(err), lifecycleclient.ReasonSizeRequiresFormatLevel1)
	}
}
