package csi

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// DeadFilesystemPods deletes the pods on this node whose filesystem has
// stopped for an error of its disk, so that what owns them makes new ones.
//
// Such a filesystem does not come back, even when the disk does. An unplanned
// failover to another server ends so: the address that the host is connected
// to serves no more. Kubelet restarts the container on the same mount, where
// it fails again, as long as the pod exists. Only a new pod gets a new mount.
type DeadFilesystemPods struct {
	Pods     NodePods
	Logger   *log.Logger
	Interval time.Duration     // between two looks; 10 s when 0
	Refused  *RefusedPublishes // those of this node's NodeServer, or nil

	mountinfo string             // /proc/self/mountinfo; tests replace it
	lstat     func(string) error // tests replace it
	ext4      ext4Errors
	told      map[string]bool         // pods without an owner that were logged
	deleted   map[string]podDeletions // by device number, until it has worked for a while
}

// podDeletions counts the deletions for one dead filesystem. Kubelet keeps a
// mount as long as a pod on the node wants the volume, so a new pod that comes
// to the node before the last one is gone gets the dead mount again. A
// ReplicaSet makes such pods. They are deleted ever more rarely.
type podDeletions struct {
	n    int
	next time.Time // none before
}

const maxPodDeletionPause = 5 * time.Minute

// NodePod is what is needed of a pod to decide on it.
type NodePod struct {
	Namespace, Name, UID string
	// Replaced: a controller makes a new pod when this one is gone. A bare
	// pod would be lost, and kubelet makes a static pod again itself. A Job
	// counts the deletion as a failure, and may end with it.
	Replaced bool
	Ending   bool
}

// NodePods lists the pods of this node, and deletes one unless another pod has
// its name by now.
type NodePods interface {
	List(ctx context.Context) ([]NodePod, error)
	Delete(ctx context.Context, pod NodePod) error
}

// Run looks each Interval until ctx ends.
func (d *DeadFilesystemPods) Run(ctx context.Context) {
	if d.Interval <= 0 {
		d.Interval = 10 * time.Second
	}
	ticker := time.NewTicker(d.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := d.look(ctx, time.Now()); err != nil {
				d.Logger.Printf("DeadFilesystemPods: %v", err)
			}
		}
	}
}

func (d *DeadFilesystemPods) look(ctx context.Context, now time.Time) error {
	path, lstat := d.mountinfo, d.lstat
	if path == "" {
		path = "/proc/self/mountinfo"
	}
	if lstat == nil {
		lstat = func(p string) error { _, err := os.Lstat(p); return err }
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	dead, on, staged := podsOnDeadFilesystems(string(raw), lstat, d.ext4.stopped)
	noPath := d.Refused.onMounts(staged, now)
	for uid, device := range noPath {
		on[uid] = device
	}
	maps.DeleteFunc(d.deleted, func(_ string, last podDeletions) bool { return now.Sub(last.next) > maxPodDeletionPause })
	if len(on) == 0 {
		d.told = nil
		return nil
	}
	pods, err := d.Pods.List(ctx)
	if err != nil {
		return fmt.Errorf("list the pods of this node: %w", err)
	}
	if d.told == nil {
		d.told = map[string]bool{}
	}
	if d.deleted == nil {
		d.deleted = map[string]podDeletions{}
	}
	before := maps.Clone(d.deleted) // two pods can share a mount
	for uid := range noPath {
		if !slices.ContainsFunc(pods, func(pod NodePod) bool { return pod.UID == uid }) {
			d.Refused.gone(uid)
		}
	}
	var errs []error
	for _, pod := range pods {
		device, ok := on[pod.UID]
		why, last := dead[device], before[device]
		if _, refused := noPath[pod.UID]; refused && why == "" {
			why = "its volume is mounted on this node without exactly one live path, and cannot be mounted again while a pod wants it"
		}
		switch {
		case !ok || pod.Ending || now.Before(last.next):
		case !pod.Replaced:
			if !d.told[pod.UID] {
				d.told[pod.UID] = true
				d.Logger.Printf("DeadFilesystemPods: pod %s/%s: %s; no controller is sure to replace the pod: delete it, or the Job that has it, and create it again", pod.Namespace, pod.Name, why)
			}
		default:
			if err := d.Pods.Delete(ctx, pod); err != nil {
				errs = append(errs, fmt.Errorf("delete pod %s/%s: %w", pod.Namespace, pod.Name, err))
				continue
			}
			d.deleted[device] = podDeletions{n: last.n + 1, next: now.Add(min(d.Interval<<min(last.n, 10), maxPodDeletionPause))}
			d.Logger.Printf("DeadFilesystemPods: deleted pod %s/%s: %s", pod.Namespace, pod.Name, why)
			if last.n >= 2 {
				d.Logger.Printf("DeadFilesystemPods: that was deletion %d for this mount: each new pod is on this node before the last one is gone, and gets the same mount. Scale what owns it to 0 and back", last.n+1)
			}
		}
	}
	return errors.Join(errs...)
}

// RefusedPublishes are the pods that wait for a volume whose mount on this node
// has no live path. A pod comes to such a mount when it is on the node before
// the last one is gone, as after a forced deletion. Kubelet makes no new mount
// while a pod wants the volume, and asks for this one again and again.
type RefusedPublishes struct {
	mu   sync.Mutex
	pods map[string]refusedPublish // by pods/<uid>/volumes/kubernetes.io~csi/<pv>/mount
}

type refusedPublish struct {
	staging string
	since   time.Time
}

// A path that is only away for a restart of its target is back within this.
const refusedPublishPause = 30 * time.Second

func (r *RefusedPublishes) refused(target, staging string, now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.pods[target]; ok {
		return
	}
	if r.pods == nil {
		r.pods = map[string]refusedPublish{}
	}
	r.pods[target] = refusedPublish{staging: staging, since: now}
}

func (r *RefusedPublishes) published(target string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.pods, target)
}

// onMounts returns, by pod UID, the devices of the pods that have waited for a
// while. It forgets those whose volume is no longer staged.
func (r *RefusedPublishes) onMounts(staged map[string]string, now time.Time) map[string]string {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	on := map[string]string{}
	for target, pod := range r.pods {
		if device, ok := staged[pod.staging]; !ok {
			delete(r.pods, target)
		} else if now.Sub(pod.since) >= refusedPublishPause {
			on[podUID(target)] = device
		}
	}
	return on
}

// gone forgets a pod that is not on the node.
func (r *RefusedPublishes) gone(uid string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	maps.DeleteFunc(r.pods, func(target string, _ refusedPublish) bool { return podUID(target) == uid })
}

// podUID returns "" for a path that is not of a pod's volume.
func podUID(mount string) string {
	before, _, ok := strings.Cut(mount, "/volumes/kubernetes.io~csi/")
	if !ok {
		return ""
	}
	return filepath.Base(before)
}

// podsOnDeadFilesystems returns, per device number, why the filesystem of a
// volume of this driver is dead, per pod UID the dead one that it has mounted,
// and per staging path the device of each, dead or not. Kubelet mounts a volume at
// plugins/kubernetes.io/csi/<driver>/<hash>/globalmount and binds that to
// pods/<uid>/volumes/kubernetes.io~csi/<pv>/mount.
func podsOnDeadFilesystems(mountinfo string, lstat func(string) error, diskSays func(device, filesystem string) string) (dead, on, staged map[string]string) {
	type mount struct{ device, point string }
	var mounts []mount
	dead, on, staged = map[string]string{}, map[string]string{}, map[string]string{}
	for _, line := range strings.Split(mountinfo, "\n") {
		f := strings.Fields(line)
		sep := slices.Index(f, "-")
		if sep < 6 || len(f) < sep+4 {
			continue
		}
		m := mount{device: f[2], point: unescapeMountinfo(f[4])}
		mounts = append(mounts, m)
		if !strings.Contains(m.point, "/plugins/kubernetes.io/csi/"+DriverName+"/") {
			continue
		}
		staged[m.point] = m.device
		why := deadFilesystem(m.point, strings.Split(f[5], ","), strings.Split(f[sep+3], ","), lstat)
		if says := diskSays(m.device, f[sep+1]); why == "" {
			why = says
		}
		if why != "" {
			dead[m.device] = why
		}
	}
	for _, m := range mounts {
		if uid := podUID(m.point); uid != "" && dead[m.device] != "" {
			on[uid] = m.device
		}
	}
	return dead, on, staged
}

// deadFilesystem says why the filesystem mounted at point has stopped for
// good, or "". XFS shuts down: its root answers no lstat. ext4 goes read-only,
// the filesystem and not the mount: a mount that was asked to be read-only has
// both. Newer kernels leave it writable and say emergency_ro, or shutdown; those
// in between say neither, see ext4Errors.
func deadFilesystem(point string, mountOptions, superOptions []string, lstat func(string) error) string {
	if err := lstat(point); errors.Is(err, syscall.EIO) {
		return "its filesystem has shut down after an error of the disk"
	}
	if slices.Contains(superOptions, "emergency_ro") || slices.Contains(superOptions, "shutdown") ||
		slices.Contains(superOptions, "ro") && slices.Contains(mountOptions, "rw") {
		return "its filesystem went read-only after an error of the disk"
	}
	return ""
}

// ext4Errors finds an ext4 that refuses each write since its journal aborted
// while its mount still says rw and nothing else. The kernel of Rocky Linux 9.7
// has such an ext4. Each refused write counts as an error in /sys/fs/ext4.
type ext4Errors struct {
	sysfs string // /sys; tests replace it
	first map[string]ext4Seen
}

// ext4Seen is a filesystem when it was first seen: its directory in sysfs,
// which another mount of the same disk does not have, and its errors by then.
// The superblock keeps those of the mounts before.
type ext4Seen struct {
	dir    os.FileInfo
	errors uint64
}

// stopped says why a filesystem is dead that is mounted from the disk with this
// number, as 8:16, or "". A disk that is gone does not come back under a mount:
// the kernel takes an NVMe disk away when it gives up to connect again. An ext4
// is dead too when it refused a write since it was first seen. Of others nothing
// is known: some have a number that is not the disk's.
func (e *ext4Errors) stopped(device, filesystem string) string {
	if filesystem != "ext4" && filesystem != "xfs" {
		return ""
	}
	sysfs := e.sysfs
	if sysfs == "" {
		sysfs = "/sys"
	}
	// The mount can name the disk by another path, the directory has the kernel's name.
	disk, err := os.Readlink(filepath.Join(sysfs, "dev/block", device))
	if _, dirErr := os.Stat(filepath.Join(sysfs, "dev/block")); errors.Is(err, os.ErrNotExist) && dirErr == nil {
		return "its disk is gone"
	}
	if err != nil || filesystem != "ext4" {
		return ""
	}
	dir := filepath.Join(sysfs, "fs/ext4", filepath.Base(disk))
	read := func(name string) string {
		raw, _ := os.ReadFile(filepath.Join(dir, name))
		return strings.TrimSpace(string(raw))
	}
	info, err := os.Stat(dir)
	count, countErr := strconv.ParseUint(read("errors_count"), 10, 64)
	if err != nil || countErr != nil {
		return ""
	}
	first, ok := e.first[device]
	if !ok || !os.SameFile(first.dir, info) {
		if e.first == nil {
			e.first = map[string]ext4Seen{}
		}
		e.first[device] = ext4Seen{dir: info, errors: count}
		return ""
	}
	// 8 is the kernel's EXT4_ERR_EROFS: an operation failed on a read-only filesystem.
	if count > first.errors &&
		(read("last_error_func") == "ext4_journal_check_start" || read("last_error_errcode") == "8") {
		return "its filesystem takes no more writes after an error of the disk"
	}
	return ""
}
