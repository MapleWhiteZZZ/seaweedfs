package csi

// The driver's calls against the kernel and iscsid of a VM, with a target in this
// process: no blockmaster, no blockvolume, no gRPC. Put into core/csi by -overlay,
// run by vm/pod_seq.py inside the CSI image's root. SWB_SEQ is the shared directory.

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/iscsi"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
)

type memDisk struct {
	mu sync.Mutex
	b  []byte
}

func (d *memDisk) Read(_ context.Context, off int64, p []byte) (int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return copy(p, d.b[off:]), nil
}

func (d *memDisk) Write(_ context.Context, off int64, p []byte) (int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return copy(d.b[off:], p), nil
}
func (d *memDisk) Sync(context.Context) error  { return nil }
func (d *memDisk) SetOperational(bool, string) {}
func (d *memDisk) Close() error                { return nil }
func (d *memDisk) Identity() frontend.Identity {
	return frontend.Identity{VolumeID: "v", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1}
}
func (d *memDisk) Open(context.Context, string) (frontend.Backend, error) { return d, nil }

type volume struct {
	t                                  *testing.T
	began                              time.Time
	name, dir, proto, fs, addr, target string
	disk                               *memDisk
	server                             interface{ Close() error }
	node                               *NodeServer
	staging, pod                       string
	volCtx, pubCtx                     map[string]string
	data                               []byte
	tries                              int
}

func (v *volume) say(format string, a ...any) {
	fmt.Printf("[%4.0f s] %s: %s\n", time.Since(v.began).Seconds(), v.name, fmt.Sprintf(format, a...))
}

func protos(t *testing.T, f func(t *testing.T, proto string)) {
	for _, proto := range strings.Fields(os.Getenv("SWB_PROTO")) {
		t.Run(proto, func(t *testing.T) { f(t, proto) })
	}
}

func newVolume(t *testing.T, name, proto, fs string, port int) *volume {
	root := os.Getenv("SWB_SEQ")
	if root == "" {
		t.Skip("only in a VM")
	}
	// mkfs.xfs makes a small filesystem only for a test.
	for _, k := range []string{"TEST_DIR", "TEST_DEV", "QA_CHECK_FS"} {
		t.Setenv(k, "x")
	}
	v := &volume{t: t, began: time.Now(), name: name, dir: filepath.Join(root, proto+"-"+name), proto: proto, fs: fs, disk: &memDisk{b: make([]byte, 64<<20)}}
	v.staging, v.pod = v.dir+"/staging", v.dir+"/pod/mount"
	for _, d := range []string{v.staging, filepath.Dir(v.pod), v.dir + "/state"} {
		if err := os.MkdirAll(d, 0o750); err != nil {
			t.Fatal(err)
		}
	}
	v.volCtx = map[string]string{"replicationFactor": "1"}
	var u syscall.Utsname
	_ = syscall.Uname(&u)
	if fs == "xfs" && u.Release[0] == '4' {
		v.volCtx[mkfsOptionsContextKey] = "-m bigtime=0,inobtcount=0,reflink=0"
	}
	v.aim(port)
	v.serve()
	t.Cleanup(func() { v.server.Close() })
	v.plugin()
	return v
}

// aim gives the volume its target.
func (v *volume) aim(port int) {
	name := strings.ToLower(v.name)
	if v.proto == "nvme" {
		v.target, v.addr = "nqn.2026-05.io.seaweedfs:"+name, fmt.Sprintf("127.0.0.1:%d", port+100)
		v.pubCtx = map[string]string{"protocol": "nvme", "nvmeAddr": v.addr, "nqn": v.target}
		return
	}
	v.target, v.addr = "iqn.2026-05.io.seaweedfs:"+name, fmt.Sprintf("127.0.0.1:%d", port)
	v.pubCtx = map[string]string{"protocol": "iscsi", "iscsiAddr": v.addr, "iqn": v.target}
}

func (v *volume) serve() {
	v.t.Helper()
	if err := v.open(); err != nil {
		v.t.Fatal(err)
	}
}

func (v *volume) open() error {
	quiet, size := log.New(io.Discard, "", 0), uint64(len(v.disk.b))
	var err error
	if v.proto == "nvme" {
		tg := nvme.NewTarget(nvme.TargetConfig{Listen: v.addr, SubsysNQN: v.target, VolumeID: "v", Provider: v.disk, Logger: quiet, Handler: nvme.HandlerConfig{BlockSize: 4096, VolumeSize: size}})
		_, err = tg.Start()
		v.server = tg
	} else {
		tg := iscsi.NewTarget(iscsi.TargetConfig{Listen: v.addr, IQN: v.target, VolumeID: "v", Provider: v.disk, Logger: quiet, Handler: iscsi.HandlerConfig{BlockSize: 4096, VolumeSize: size}})
		_, err = tg.Start()
		v.server = tg
	}
	return err
}

// plugin is a plugin that has just started: it knows what its state directory says.
func (v *volume) plugin() {
	v.node = NewDefaultNodeServerWithState("n1", "iqn.2026-05.io.seaweedfs", "nqn.2026-05.io.seaweedfs", v.dir+"/state", nil, nil)
}

func (v *volume) capability() *csipb.VolumeCapability {
	return &csipb.VolumeCapability{
		AccessMode: &csipb.VolumeCapability_AccessMode{Mode: csipb.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
		AccessType: &csipb.VolumeCapability_Mount{Mount: &csipb.VolumeCapability_MountVolume{FsType: v.fs}},
	}
}

func (v *volume) stageOnce() error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute) // as kubelet
	defer cancel()
	_, err := v.node.NodeStageVolume(ctx, &csipb.NodeStageVolumeRequest{VolumeId: v.name, StagingTargetPath: v.staging, VolumeCapability: v.capability(), PublishContext: v.pubCtx, VolumeContext: v.volCtx})
	return err
}

// until calls f again and again, as kubelet does.
func (v *volume) until(what string, f func() error) {
	v.t.Helper()
	for i := 1; ; i++ {
		err := f()
		if err == nil {
			v.say("%s: OK (call %d)", what, i)
			return
		}
		v.say("%s: %v", what, err)
		if i == cmp.Or(v.tries, 25) {
			v.t.Fatalf("%s failed %d times", what, i)
		}
		time.Sleep(2 * time.Second)
	}
}

func (v *volume) up() {
	v.t.Helper()
	v.until("NodeStageVolume", v.stageOnce)
	v.until("NodePublishVolume", func() error {
		_, err := v.node.NodePublishVolume(context.Background(), &csipb.NodePublishVolumeRequest{VolumeId: v.name, StagingTargetPath: v.staging, TargetPath: v.pod, VolumeCapability: v.capability(), PublishContext: v.pubCtx, VolumeContext: v.volCtx})
		return err
	})
}

func (v *volume) unpublish() error {
	_, err := v.node.NodeUnpublishVolume(context.Background(), &csipb.NodeUnpublishVolumeRequest{VolumeId: v.name, TargetPath: v.pod})
	return err
}

func (v *volume) unstage() error {
	_, err := v.node.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: v.name, StagingTargetPath: v.staging})
	return err
}

func (v *volume) down() {
	v.t.Helper()
	v.until("NodeUnpublishVolume", v.unpublish)
	v.until("NodeUnstageVolume", v.unstage)
	v.gone()
}

func (v *volume) mounts(path string) (n int) {
	b, _ := os.ReadFile("/proc/self/mountinfo")
	for _, l := range strings.Split(string(b), "\n") {
		if f := strings.Fields(l); len(f) > 4 && f[4] == path {
			n++
		}
	}
	return n
}

// attached counts the sessions (iSCSI) or controllers (NVMe) of the volume.
func (v *volume) attached() (n int) {
	pattern := "/sys/class/iscsi_session/session*/targetname"
	if v.proto == "nvme" {
		pattern = "/sys/class/nvme/nvme*/subsysnqn"
	}
	files, _ := filepath.Glob(pattern)
	for _, f := range files {
		if b, _ := os.ReadFile(f); strings.TrimSpace(string(b)) == v.target {
			n++
		}
	}
	return n
}

func (v *volume) gone() {
	v.t.Helper()
	m, a := v.mounts(v.pod)+v.mounts(v.staging), v.attached()
	v.say("mounts left: %d, sessions left: %d", m, a)
	if m != 0 || a != 0 {
		v.t.Fatal("the volume is not detached")
	}
}

func (v *volume) write() {
	v.t.Helper()
	v.data = bytes.Repeat([]byte("precious"), 1<<17)
	if err := os.WriteFile(v.pod+"/f", v.data, 0o600); err != nil {
		v.t.Fatal(err)
	}
	syscall.Sync()
	v.say("a file of %d bytes is written", len(v.data))
}

func (v *volume) same(path string) {
	v.t.Helper()
	b, err := os.ReadFile(path + "/f")
	v.say("the file is the same: %t (%v)", bytes.Equal(b, v.data), err)
	if !bytes.Equal(b, v.data) {
		v.t.Fatal("the file is lost")
	}
}

func (v *volume) run(what string, c *exec.Cmd) {
	out, err := c.CombinedOutput()
	v.say("%s: %q, %v", what, strings.Join(strings.Fields(string(out)), " "), err)
	if err != nil {
		v.t.Errorf("%s: %v", what, err)
	}
}

// records says what the two databases of open-iscsi have: the one that the image's
// iscsiadm writes (/etc/iscsi, which is the node's), and the one of the node's.
func (v *volume) records() {
	for _, where := range []string{"/etc/iscsi/nodes", "/proc/1/root/var/lib/iscsi/nodes"} {
		out, _ := exec.Command("sh", "-c", "grep -rH node.startup "+where+" 2>&1").CombinedOutput()
		v.say("records in %s: %q", where, strings.TrimSpace(string(out)))
	}
}

// handOver is an upgrade of the plugin while the volume is attached: the next one
// resizes the disk, detaches the volume, and attaches it again.
func (v *volume) handOver() {
	v.t.Helper()
	v.records()
	v.plugin()
	own := &realISCSIUtil{}
	v.say("the iscsiadm of the fixed plugin: %v", own.nodeISCSIAdm())
	v.run("version", own.iscsiadm(context.Background(), "--version"))
	v.run("rescan", own.iscsiadm(context.Background(), "-m", "node", "-T", v.target, "--rescan"))
	v.down()
	v.records()
	v.up()
	v.same(v.pod)
	v.records()
	v.down()
	// What the iscsi service of the node runs at boot. The volume may be on another node by then.
	out, err := own.iscsiadm(context.Background(), "-m", "node", "--loginall=automatic").CombinedOutput()
	v.say("loginall=automatic: %q, %v", strings.Join(strings.Fields(string(out)), " "), err)
	v.gone()
}

// A volume that the plugin of trunk attached, with the iscsiadm of the image. The
// next plugin uses that of the node, which has no record of this login.
func TestSeqUpgradeTrunk(t *testing.T) {
	v := newVolume(t, "upgrade", "iscsi", "ext4", 24601)
	v.tries = 3
	v.node.iscsiUtil = &realISCSIUtil{procRoot: "/none"}
	v.say("the iscsiadm of trunk: %v", v.node.iscsiUtil.(*realISCSIUtil).nodeISCSIAdm())
	v.run("version", exec.Command("iscsiadm", "--version"))
	v.up()
	v.write()
	v.handOver()
}

// The same without trunk: the record of a volume that is attached is removed.
func TestSeqUpgradeNoRecord(t *testing.T) {
	v := newVolume(t, "norecord", "iscsi", "ext4", 24605)
	v.tries = 3
	v.up()
	v.write()
	v.records()
	for _, where := range []string{"/etc/iscsi/nodes", "/proc/1/root/var/lib/iscsi/nodes"} {
		if err := os.RemoveAll(filepath.Join(where, v.target)); err != nil {
			t.Fatal(err)
		}
	}
	v.handOver()
}

// The disk of a mounted XFS goes away for longer than the initiator waits.
func TestSeqDeadFilesystem(t *testing.T) {
	protos(t, func(t *testing.T, proto string) {
		v := newVolume(t, "dead", proto, "xfs", 24602)
		v.up()
		v.write()
		v.server.Close()
		v.say("the target is gone")
		files, _ := filepath.Glob("/sys/class/iscsi_session/session*/recovery_tmo")
		if proto == "nvme" {
			files, _ = filepath.Glob("/sys/class/nvme/nvme*/ctrl_loss_tmo")
		}
		for _, f := range files {
			if err := os.WriteFile(f, []byte("5\n"), 0o644); err != nil {
				v.say("%v", err)
			}
		}
		go func() {
			for {
				f, err := os.Create(v.pod + "/w")
				if err != nil {
					return
				}
				_, _ = f.Write(make([]byte, 4096))
				_ = f.Sync()
				f.Close()
			}
		}()
		var st syscall.Stat_t
		for !errors.Is(syscall.Lstat(v.pod, &st), syscall.EIO) {
			if time.Since(v.began) > 15*time.Minute {
				t.Fatal("the filesystem does not shut down")
			}
			time.Sleep(time.Second)
		}
		v.say("lstat of the pod's path: %v; of the staging path: %v", syscall.Lstat(v.pod, &st), syscall.Lstat(v.staging, &st))
		v.down()
		v.serve()
		v.up()
		v.same(v.pod)
		v.down()
	})
}

func TestSeqMountedTwice(t *testing.T) {
	protos(t, func(t *testing.T, proto string) {
		v := newVolume(t, "twice", proto, "ext4", 24603)
		v.up()
		v.write()
		v.run("the second mount", exec.Command("mount", "--bind", v.staging, v.pod))
		v.say("mounts at the pod's path: %d", v.mounts(v.pod))
		for i := 1; i <= 2; i++ {
			err := v.unpublish()
			v.say("NodeUnpublishVolume %d: %v; mounts at the pod's path: %d", i, err, v.mounts(v.pod))
			v.same(v.staging)
			if (err == nil) != (i == 2) {
				t.Errorf("call %d: %v", i, err)
			}
		}
		v.until("NodeUnstageVolume", v.unstage)
		v.gone()
	})
}

func TestSeqMkfsCutOff(t *testing.T) {
	const real, calls = "/usr/sbin/mkfs.xfs.real", "/mkfs.calls"
	protos(t, func(t *testing.T, proto string) {
		v := newVolume(t, "cut", proto, "xfs", 24604)
		if _, err := os.Stat(real); err != nil {
			if err := os.Rename("/usr/sbin/mkfs.xfs", real); err != nil {
				t.Fatal(err)
			}
		}
		// The first run is killed in place of its 12th write.
		if err := os.WriteFile("/usr/sbin/mkfs.xfs", []byte("#!/bin/sh\nif [ -e "+calls+" ]; then echo \"$@\" >> "+calls+"; exec "+real+" \"$@\"; fi\necho \"$@\" >> "+calls+"; DIE_AT=12 LD_PRELOAD=/die.so exec "+real+" \"$@\"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		_ = os.Remove(calls)
		v.until("NodeStageVolume, until it has run mkfs.xfs once", func() error {
			err := v.stageOnce()
			if b, _ := os.ReadFile(calls); len(b) > 0 {
				v.say("the call that ran mkfs.xfs: %v", err)
				if err == nil {
					t.Fatal("mkfs.xfs was not cut off")
				}
				return nil
			}
			return errors.Join(err, errors.New("mkfs.xfs has not run"))
		})
		v.up()
		b, _ := os.ReadFile(calls)
		v.say("mkfs.xfs ran as %q", b)
		v.write()
		v.down()
		v.up()
		v.same(v.pod)
		v.down()
		if n := bytes.Count(b, []byte("\n")); n != 2 {
			t.Errorf("mkfs.xfs ran %d times", n)
		}
	})
}
