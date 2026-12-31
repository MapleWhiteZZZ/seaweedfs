package csi

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A claim gets larger in two calls, while its pod goes on.
// ControllerExpandVolume makes the volume larger, which blockmaster does on the
// replicas first. NodeExpandVolume makes the node that has it mounted look at
// the size of the disk again, and the filesystem fill the disk.
//
// Neither answers FailedPrecondition. Kubernetes takes it for a driver that
// cannot do this while the volume is in use, and does not ask again until no
// pod uses the volume.

const (
	// deviceSizeWait bounds one NodeExpandVolume's wait for the new size of the
	// disk. Kubelet calls again.
	deviceSizeWait = 10 * time.Second
	// deviceSizePoll is how often it asks the disk for its size meanwhile.
	deviceSizePoll = 500 * time.Millisecond
)

func (s *ControllerServer) ControllerExpandVolume(ctx context.Context, req *csipb.ControllerExpandVolumeRequest) (*csipb.ControllerExpandVolumeResponse, error) {
	if req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}
	if s.provisioner == nil {
		return nil, status.Error(codes.Unimplemented, "dynamic provisioning is not configured")
	}
	size, err := capacityFromRange(req.GetCapacityRange())
	if err != nil {
		return nil, err
	}
	size, err = s.provisioner.ExpandVolume(ctx, req.GetVolumeId(), size)
	if err != nil {
		code := status.Code(err)
		if code == codes.Unknown || code == codes.FailedPrecondition {
			code = codes.Internal
		}
		return nil, status.Error(code, status.Convert(err).Message())
	}
	return &csipb.ControllerExpandVolumeResponse{CapacityBytes: int64(size), NodeExpansionRequired: true}, nil
}

func (s *NodeServer) NodeExpandVolume(ctx context.Context, req *csipb.NodeExpandVolumeRequest) (*csipb.NodeExpandVolumeResponse, error) {
	volumeID, path := req.GetVolumeId(), req.GetVolumePath()
	if volumeID == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}
	if path == "" {
		return nil, status.Error(codes.InvalidArgument, "volume path is required")
	}
	if s.mountUtil == nil {
		return nil, status.Error(codes.Internal, "mount utility is not configured")
	}
	// The mount of a pod may be read-only, that of the stage is not.
	if staging := req.GetStagingTargetPath(); staging != "" {
		path = staging
	}
	unlock, err := s.volumeOps.lock(ctx, volumeID)
	if err != nil {
		return nil, err
	}
	defer unlock()
	mounted, err := s.mountUtil.IsMounted(ctx, path)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "check mount: %v", err)
	}
	if !mounted {
		return nil, status.Errorf(codes.NotFound, "volume %s is not mounted at %q", volumeID, path)
	}
	want := req.GetCapacityRange().GetRequiredBytes()
	dev, err := s.deviceOfSize(ctx, path, want)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "volume %s: read the size of its disk: %v", volumeID, err)
	}
	if dev.SizeBytes < want {
		return nil, status.Errorf(codes.Unavailable, "volume %s: its disk %s still has %d bytes on this node, not %d", volumeID, dev.Name, dev.SizeBytes, want)
	}
	if err := s.mountUtil.GrowFilesystem(ctx, path, dev); err != nil {
		return nil, status.Errorf(codes.Internal, "volume %s: %v", volumeID, err)
	}
	s.logger.Printf("volume %s: its %s filesystem fills %s, %d bytes", volumeID, dev.Filesystem, dev.Name, dev.SizeBytes)
	return &csipb.NodeExpandVolumeResponse{CapacityBytes: dev.SizeBytes}, nil
}

// deviceOfSize reads the disk mounted at path. While it has fewer bytes than
// want, the host is made to ask the volume for its size again, for a while.
func (s *NodeServer) deviceOfSize(ctx context.Context, path string, want int64) (MountedDevice, error) {
	ctx, cancel := context.WithTimeout(ctx, deviceSizeWait)
	defer cancel()
	tick := time.NewTicker(deviceSizePoll)
	defer tick.Stop()
	for {
		dev, err := s.mountUtil.MountedDevice(ctx, path)
		if err != nil || dev.SizeBytes >= want {
			return dev, err
		}
		if err := s.mountUtil.RescanDevice(ctx, dev.Name); err != nil {
			return dev, err
		}
		select {
		case <-ctx.Done():
			return dev, nil
		case <-tick.C:
		}
	}
}

// MountedDevice is the block device of a mount, as this host sees it.
type MountedDevice struct {
	Name       string // in /dev and /sys/class/block
	Filesystem string // its type, as mounted
	SizeBytes  int64
}

func (r *realMountUtil) MountedDevice(_ context.Context, target string) (MountedDevice, error) {
	return mountedDevice("/proc/self/mountinfo", "/sys", target)
}

func mountedDevice(mountinfoPath, sysRoot, target string) (MountedDevice, error) {
	dev, filesystem, err := deviceMountedAt(mountinfoPath, sysRoot, target)
	if err != nil {
		return MountedDevice{}, err
	}
	raw, err := os.ReadFile(filepath.Join(dev, "size"))
	if err != nil {
		return MountedDevice{}, err
	}
	sectors, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil {
		return MountedDevice{}, fmt.Errorf("size of %s: %w", filepath.Base(dev), err)
	}
	return MountedDevice{Name: filepath.Base(dev), Filesystem: filesystem, SizeBytes: sectors * 512}, nil
}

func (r *realMountUtil) RescanDevice(_ context.Context, name string) error {
	return rescanDevice("/sys", name)
}

// rescanDevice makes the host ask for the size of the block device name again,
// on every path to it: a SCSI disk has a file for that, an NVMe namespace has
// it in its controller, and with native multipath in each controller of its
// subsystem.
func rescanDevice(sysRoot, name string) error {
	var files []string
	for _, f := range []string{"rescan", "rescan_controller", "nvme*/rescan_controller"} {
		found, err := filepath.Glob(filepath.Join(sysRoot, "class", "block", name, "device", f))
		if err != nil {
			return err
		}
		files = append(files, found...)
	}
	if len(files) == 0 {
		return fmt.Errorf("the size of %s cannot be read again while it is attached; it is read when the pod is started again", name)
	}
	var errs []error
	for _, f := range files {
		if err := os.WriteFile(f, []byte("1"), 0o200); err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) == len(files) {
		return errors.Join(errs...)
	}
	return nil
}

func (r *realMountUtil) GrowFilesystem(ctx context.Context, target string, dev MountedDevice) error {
	argv, err := growFilesystemCommand(target, dev)
	if err != nil {
		return err
	}
	if out, err := exec.CommandContext(ctx, argv[0], argv[1:]...).CombinedOutput(); err != nil {
		return fmt.Errorf("%s: %s: %w", argv[0], out, err)
	}
	return nil
}

// growFilesystemCommand is the command that makes a mounted filesystem fill its
// disk. It does nothing to one that does.
func growFilesystemCommand(target string, dev MountedDevice) ([]string, error) {
	switch dev.Filesystem {
	case "xfs":
		return []string{"xfs_growfs", target}, nil
	case "ext2", "ext3", "ext4":
		return []string{"resize2fs", "/dev/" + dev.Name}, nil
	}
	return nil, fmt.Errorf("a %s filesystem cannot be made larger here", dev.Filesystem)
}
