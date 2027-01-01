package csi

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *stubProvisioner) ExpandVolume(_ context.Context, volumeID string, sizeBytes uint64) (uint64, error) {
	s.expansions = append(s.expansions, VolumeSpec{VolumeID: volumeID, SizeBytes: sizeBytes})
	return sizeBytes, s.err
}

func (f *fakeLifecycleClient) ExpandVolume(_ context.Context, req *control.ExpandVolumeRequest, _ ...grpc.CallOption) (*control.ExpandVolumeResponse, error) {
	f.expandReq = req
	return &control.ExpandVolumeResponse{SizeBytes: 2 * req.GetSizeBytes()}, nil
}

func (m *mockMountUtil) MountedDevice(context.Context, string) (MountedDevice, error) {
	return MountedDevice{}, errors.New("this test has no disk")
}

func (m *mockMountUtil) RescanDevice(context.Context, string) error {
	return errors.New("this test has no disk")
}

func (m *mockMountUtil) GrowFilesystem(context.Context, string, MountedDevice) error {
	return errors.New("this test has no disk")
}

// diskMountUtil has disk mounted at every path. Its volume has volumeBytes,
// which the host sees after it asked staleRescans+1 times.
type diskMountUtil struct {
	*mockMountUtil
	disk                        MountedDevice
	volumeBytes                 int64
	staleRescans                int
	deviceErr, rescanErr, fsErr error
}

func (m *diskMountUtil) MountedDevice(context.Context, string) (MountedDevice, error) {
	return m.disk, m.deviceErr
}

func (m *diskMountUtil) RescanDevice(_ context.Context, name string) error {
	m.calls = append(m.calls, "rescan:"+name)
	if m.staleRescans--; m.staleRescans < 0 {
		m.disk.SizeBytes = m.volumeBytes
	}
	return m.rescanErr
}

func (m *diskMountUtil) GrowFilesystem(_ context.Context, target string, dev MountedDevice) error {
	m.calls = append(m.calls, "grow:"+target+":"+dev.Name)
	return m.fsErr
}

func TestTheDriverSaysThatItExpandsVolumesInUse(t *testing.T) {
	ctx := context.Background()
	plugin, err := NewIdentityServer().GetPluginCapabilities(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(plugin.GetCapabilities(), func(c *csipb.PluginCapability) bool {
		return c.GetVolumeExpansion().GetType() == csipb.PluginCapability_VolumeExpansion_ONLINE
	}) {
		t.Errorf("the plugin says %v", plugin)
	}
	for _, tc := range []struct {
		s    *ControllerServer
		want bool
	}{{NewControllerServer(nil), false}, {NewControllerServerWithProvisioner(nil, &stubProvisioner{}), true}} {
		resp, err := tc.s.ControllerGetCapabilities(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if got := slices.ContainsFunc(resp.GetCapabilities(), func(c *csipb.ControllerServiceCapability) bool {
			return c.GetRpc().GetType() == csipb.ControllerServiceCapability_RPC_EXPAND_VOLUME
		}); got != tc.want {
			t.Errorf("provisioner %v: the controller says %t; want %t", tc.s.provisioner, got, tc.want)
		}
	}
}

func TestAClaimIsMadeLargerByTheMaster(t *testing.T) {
	prov := &stubProvisioner{}
	s := NewControllerServerWithProvisioner(nil, prov)
	resp, err := s.ControllerExpandVolume(context.Background(), &csipb.ControllerExpandVolumeRequest{
		VolumeId: "v1", CapacityRange: &csipb.CapacityRange{RequiredBytes: 1<<30 + 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	if want := (VolumeSpec{VolumeID: "v1", SizeBytes: 1<<30 + 4096}); !slices.Equal(prov.expansions, []VolumeSpec{want}) {
		t.Errorf("the master was asked for %+v; want %+v", prov.expansions, want)
	}
	if resp.GetCapacityBytes() != 1<<30+4096 || !resp.GetNodeExpansionRequired() {
		t.Errorf("answer %v; want 1 GiB and one block, and the node to go on", resp)
	}

	client := &fakeLifecycleClient{}
	size, err := NewControlLifecycleProvisioner(client).ExpandVolume(context.Background(), "v1", 8192)
	if err != nil || size != 16384 || client.expandReq.GetVolumeId() != "v1" || client.expandReq.GetSizeBytes() != 8192 {
		t.Errorf("the master got %v and the driver %d, %v; want v1 with 8192 bytes, and its answer", client.expandReq, size, err)
	}
}

// Kubernetes takes FailedPrecondition for "not while it is in use", and does
// not ask again until no pod uses the volume.
func TestAFailedExpansionTellsWhetherToAskAgain(t *testing.T) {
	const gib = 1 << 30
	for _, tc := range []struct {
		name string
		id   string
		size int64
		err  error
		want codes.Code
	}{
		{"no volume id", "", gib, nil, codes.InvalidArgument},
		{"no size", "v1", 0, nil, codes.InvalidArgument},
		{"more than a volume can have", "v1", 1 << 50, nil, codes.OutOfRange},
		{"a replica is away", "v1", gib, status.Error(codes.Unavailable, "r2 has less"), codes.Unavailable},
		{"the master does not answer", "v1", gib, status.Error(codes.DeadlineExceeded, "late"), codes.DeadlineExceeded},
		{"no such volume", "v1", gib, status.Error(codes.NotFound, "v1 not found"), codes.NotFound},
		{"a replica cannot", "v1", gib, status.Error(codes.FailedPrecondition, "r2: no space left"), codes.Internal},
		{"no status", "v1", gib, errors.New("broken"), codes.Internal},
	} {
		s := NewControllerServerWithProvisioner(nil, &stubProvisioner{err: tc.err})
		resp, err := s.ControllerExpandVolume(context.Background(), &csipb.ControllerExpandVolumeRequest{
			VolumeId: tc.id, CapacityRange: &csipb.CapacityRange{RequiredBytes: tc.size},
		})
		if status.Code(err) != tc.want {
			t.Errorf("%s: answer %v, %v; want code %v", tc.name, resp, err, tc.want)
		}
		if tc.err != nil && !strings.Contains(err.Error(), status.Convert(tc.err).Message()) {
			t.Errorf("%s: %v does not say why", tc.name, err)
		}
	}
	if _, err := NewControllerServer(nil).ControllerExpandVolume(context.Background(), &csipb.ControllerExpandVolumeRequest{VolumeId: "v1"}); status.Code(err) != codes.Unimplemented {
		t.Errorf("without a provisioner: %v; want Unimplemented", err)
	}
}

func TestTheFilesystemFillsTheDiskOnceTheNodeSeesItsSize(t *testing.T) {
	const stage, pod = "/stage/v1", "/pods/p1/mount"
	for _, tc := range []struct {
		name  string
		set   func(*diskMountUtil)
		req   *csipb.NodeExpandVolumeRequest
		want  codes.Code
		calls []string
		took  time.Duration
	}{
		{"the node has to ask again", func(m *diskMountUtil) {}, nil, codes.OK, []string{"rescan:sdb", "grow:" + stage + ":sdb"}, deviceSizePoll},
		{"it sees the size already", func(m *diskMountUtil) { m.disk.SizeBytes = 200 }, nil, codes.OK, []string{"grow:" + stage + ":sdb"}, 0},
		{"only the path of the pod is given", func(m *diskMountUtil) { m.disk.SizeBytes = 200 },
			&csipb.NodeExpandVolumeRequest{VolumeId: "v1", VolumePath: pod, CapacityRange: &csipb.CapacityRange{RequiredBytes: 200}},
			codes.OK, []string{"grow:" + pod + ":sdb"}, 0},
		{"the volume shows it a little later", func(m *diskMountUtil) { m.staleRescans = 1 }, nil, codes.OK,
			[]string{"rescan:sdb", "rescan:sdb", "grow:" + stage + ":sdb"}, 2 * deviceSizePoll},
		{"the volume does not show it", func(m *diskMountUtil) { m.volumeBytes = 100 }, nil, codes.Unavailable, nil, deviceSizeWait},
		{"the disk cannot be asked", func(m *diskMountUtil) { m.rescanErr = errors.New("a multipath map") }, nil, codes.Internal, nil, 0},
		{"the disk cannot be read", func(m *diskMountUtil) { m.deviceErr = errors.New("two mounts") }, nil, codes.Internal, nil, 0},
		{"the filesystem cannot", func(m *diskMountUtil) { m.fsErr = errors.New("xfs_growfs") }, nil, codes.Internal, nil, deviceSizePoll},
		{"nothing is mounted", func(m *diskMountUtil) { delete(m.mounted, stage) }, nil, codes.NotFound, []string{}, 0},
		{"the mount table cannot be read", func(m *diskMountUtil) { m.isMountedErr = errors.New("mountinfo") }, nil, codes.Internal, []string{}, 0},
		{"no volume id", func(m *diskMountUtil) {}, &csipb.NodeExpandVolumeRequest{VolumePath: pod}, codes.InvalidArgument, []string{}, 0},
		{"no path", func(m *diskMountUtil) {}, &csipb.NodeExpandVolumeRequest{VolumeId: "v1"}, codes.InvalidArgument, []string{}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mm := &diskMountUtil{mockMountUtil: newMockMountUtil(), disk: MountedDevice{Name: "sdb", Filesystem: "xfs", SizeBytes: 100}, volumeBytes: 200}
				mm.mounted[stage], mm.mounted[pod] = true, true
				tc.set(mm)
				req := tc.req
				if req == nil {
					req = &csipb.NodeExpandVolumeRequest{VolumeId: "v1", VolumePath: pod, StagingTargetPath: stage, CapacityRange: &csipb.CapacityRange{RequiredBytes: 200}}
				}
				start := time.Now()
				resp, err := NewNodeServer(NodeConfig{NodeID: "node-a", MountUtil: mm}).NodeExpandVolume(t.Context(), req)
				if status.Code(err) != tc.want || err == nil && resp.GetCapacityBytes() != 200 {
					t.Errorf("answer %v, %v; want code %v", resp, err, tc.want)
				}
				if tc.calls != nil && !slices.Equal(mm.calls, tc.calls) {
					t.Errorf("calls %q; want %q", mm.calls, tc.calls)
				}
				if took := time.Since(start); took != tc.took {
					t.Errorf("it took %v; want %v", took, tc.took)
				}
			})
		})
	}
}

func TestTheSizeOfADiskIsReadFromTheKernel(t *testing.T) {
	sys, staging := t.TempDir(), t.TempDir()
	fakeSysfs(t, sys, map[string]string{
		"devices/virtual/nvme-subsystem/nvme-subsys0/nvme0n1/size": "2048\n",
		"dev/block/259:0": "->devices/virtual/nvme-subsystem/nvme-subsys0/nvme0n1",
	})
	got, err := mountedDevice(writeMountinfo(t, staging, "259:0"), sys, staging)
	if want := (MountedDevice{Name: "nvme0n1", Filesystem: "ext4", SizeBytes: 1 << 20}); err != nil || got != want {
		t.Fatalf("got %+v, %v; want %+v", got, err, want)
	}
}

func TestADiskIsAskedForItsSizeOnEveryPath(t *testing.T) {
	for _, tc := range []struct {
		name  string
		disk  string
		sysfs map[string]string
		asked []string // nil: it cannot be asked
	}{
		{"SCSI", "sdb", map[string]string{
			"class/block/sdb/device/rescan": "", "class/block/sdb/device/state": "running",
		}, []string{"class/block/sdb/device/rescan"}},
		{"NVMe, the device of a controller", "nvme0n1", map[string]string{
			"class/block/nvme0n1/device/rescan_controller": "", "class/block/nvme1n1/device/rescan_controller": "",
		}, []string{"class/block/nvme0n1/device/rescan_controller"}},
		{"NVMe, the device of a subsystem", "nvme0n1", map[string]string{
			"class/block/nvme0n1/device/nvme0/rescan_controller": "", "class/block/nvme0n1/device/nvme1/rescan_controller": "",
			"class/block/nvme0n1/device/nvme0n1/size": "8",
		}, []string{"class/block/nvme0n1/device/nvme0/rescan_controller", "class/block/nvme0n1/device/nvme1/rescan_controller"}},
		{"a multipath map", "dm-0", map[string]string{"class/block/dm-0/slaves/sdb/": "/"}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sys := t.TempDir()
			fakeSysfs(t, sys, tc.sysfs)
			if err := rescanDevice(sys, tc.disk); (err == nil) != (tc.asked != nil) {
				t.Fatalf("error %v; want one: %t", err, tc.asked == nil)
			}
			var asked []string
			for rel := range tc.sysfs {
				if b, err := os.ReadFile(filepath.Join(sys, rel)); err == nil && string(b) == "1" {
					asked = append(asked, rel)
				}
			}
			slices.Sort(asked)
			if !slices.Equal(asked, tc.asked) {
				t.Errorf("asked %q; want %q", asked, tc.asked)
			}
		})
	}
}

func TestAFilesystemIsMadeLargerByItsOwnTool(t *testing.T) {
	for filesystem, want := range map[string][]string{
		"xfs":  {"xfs_growfs", "/stage/v1"},
		"ext4": {"resize2fs", "/dev/sdb"},
		"vfat": nil,
	} {
		got, err := growFilesystemCommand("/stage/v1", MountedDevice{Name: "sdb", Filesystem: filesystem})
		if !slices.Equal(got, want) || (err == nil) != (want != nil) {
			t.Errorf("%s: %q, %v; want %q", filesystem, got, err, want)
		}
	}
}
