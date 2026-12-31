package nvme_test

import (
	"context"
	"encoding/binary"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

const (
	changedNSLogPage = 0x04
	// sizeNoticeDW0 is Notice, Namespace Attribute Changed, Changed Namespace
	// List log page.
	sizeNoticeDW0 = uint32(0x02) | uint32(0x00)<<8 | uint32(changedNSLogPage)<<16
)

// liveSize is the size of a volume that gets larger while a host uses it.
type liveSize struct {
	bytes atomic.Uint64
	reads atomic.Uint32
}

func newLiveSize(bytes uint64) *liveSize {
	z := &liveSize{}
	z.bytes.Store(bytes)
	return z
}

func (z *liveSize) now() uint64 {
	z.reads.Add(1)
	return z.bytes.Load()
}

// The volume gets larger while the host is connected: the request that the host
// left with the controller ends with a notice, and the log page that it names
// lists the namespace once. Until that read, a volume that gets larger again is
// the same event.
func TestAHostHearsThatItsVolumeGotLarger(t *testing.T) {
	size := newLiveSize(1 << 20)
	_, cli := newAdminHarness(t, nvme.HandlerConfig{SizeNow: size.now})

	aer := cli.adminAER(t)
	expectNoSizeNotice(t, cli, size)
	size.bytes.Store(2 << 20)
	expectNotice(t, cli, aer, sizeNoticeDW0)

	size.bytes.Store(3 << 20)
	aer = cli.adminAER(t)
	expectNoSizeNotice(t, cli, size)
	expectChangedNamespace(t, cli, 1)
	expectNoSizeNotice(t, cli, size)
	expectChangedNamespace(t, cli, 0)
	size.bytes.Store(4 << 20)
	expectNotice(t, cli, aer, sizeNoticeDW0)
}

// The read of the page ends the event, unless it fails or retains the event.
func TestANamespaceEventLastsUntilItsPageIsRead(t *testing.T) {
	for _, tc := range []struct {
		name   string
		offset uint32
		retain bool
		notice bool
	}{
		{"the page was read", 0, false, false},
		{"the read retained the event", 0, true, true},
		{"the read failed", 4096, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			size := newLiveSize(1 << 20)
			_, cli := newAdminHarness(t, nvme.HandlerConfig{SizeNow: size.now})

			size.bytes.Store(2 << 20)
			status, _ := cli.adminGetLogPageAt(t, changedNSLogPage, 1023, tc.offset, tc.retain)
			if failed := status != 0; failed != (tc.offset > 0) {
				t.Fatalf("GetLogPage at offset %d: status 0x%04x", tc.offset, status)
			}

			aer := cli.adminAER(t)
			if !tc.notice {
				expectNoSizeNotice(t, cli, size)
				return
			}
			expectNotice(t, cli, aer, sizeNoticeDW0)
		})
	}
}

// A path and a size that both changed give two notices.
func TestAPathAndASizeThatChangedGiveTwoNotices(t *testing.T) {
	ana, size := newMutableANAEventProvider(nvme.ANAOptimized, 7), newLiveSize(1<<20)
	_, cli := newAdminHarness(t, nvme.HandlerConfig{ANA: ana, SizeNow: size.now})

	ana.changeCount.Store(8)
	size.bytes.Store(2 << 20)
	expectANANotice(t, cli, cli.adminAER(t))
	expectNotice(t, cli, cli.adminAER(t), sizeNoticeDW0)
}

// Only a volume that can get larger offers the notice and its log page, and a
// host that switched the notice off gets none.
func TestTheNamespaceNoticeIsOfferedForAVolumeThatCanGetLarger(t *testing.T) {
	size := newLiveSize(1 << 20)
	for _, now := range []func() uint64{nil, size.now} {
		_, cli := newAdminHarness(t, nvme.HandlerConfig{SizeNow: now})
		can := now != nil

		status, data := cli.adminIdentify(t, 0x01, 0)
		expectStatusSuccess(t, status, "Identify Controller")
		if oaes := idCtrlU32LE(t, data, idCtrlOffsetOAES); (oaes == 1<<8) != can || (oaes == 0) == can {
			t.Fatalf("OAES 0x%08x of a volume that can get larger: %t", oaes, can)
		}
		if status, _ := cli.adminSetFeatures(t, 0x0B, 1<<8); (status == 0) != can {
			t.Fatalf("Set Features with the notice: status 0x%04x, can get larger: %t", status, can)
		}
		if status, _ := cli.adminGetLogPage(t, changedNSLogPage, 1023); (status == 0) != can {
			t.Fatalf("GetLogPage(Changed Namespace List): status 0x%04x, can get larger: %t", status, can)
		}
		if !can {
			continue
		}
		status, _ = cli.adminSetFeatures(t, 0x0B, 0)
		expectStatusSuccess(t, status, "Set Features: no events")
		cli.adminAER(t)
		size.bytes.Store(2 << 20)
		expectNoSizeNotice(t, cli, size)
	}
}

// expectNoSizeNotice lets the target look at the size a few times. The next
// answer on the queue must then be the Keep Alive's, not the parked AER's.
func expectNoSizeNotice(t *testing.T, cli *nvmeClient, size *liveSize) {
	t.Helper()
	want := size.reads.Load() + 3
	looked := func(context.Context) (bool, error) { return size.reads.Load() >= want, nil }
	ctx, cancel := waits.Deadline(t, context.Background(), 5*time.Second)
	defer cancel()
	if err := waits.Poll(ctx, "the target looks at the size", 10*time.Millisecond, looked); err != nil {
		t.Fatal(err)
	}
	expectStatusSuccess(t, cli.adminKeepAlive(t), "Keep Alive with a parked AER")
}

// expectChangedNamespace reads the Changed Namespace List: want is its only
// entry, or 0 for none.
func expectChangedNamespace(t *testing.T, cli *nvmeClient, want uint32) {
	t.Helper()
	status, page := cli.adminGetLogPage(t, changedNSLogPage, 1023)
	expectStatusSuccess(t, status, "GetLogPage(Changed Namespace List)")
	if len(page) != 4096 || binary.LittleEndian.Uint32(page) != want || binary.LittleEndian.Uint32(page[4:]) != 0 {
		t.Fatalf("the page has %d bytes and starts with %x, want namespace %d alone", len(page), page[:min(len(page), 8)], want)
	}
}
