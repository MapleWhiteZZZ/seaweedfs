package csi

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"slices"
	"strings"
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
	Interval time.Duration // between two looks; 10 s when 0

	mountinfo string             // /proc/self/mountinfo; tests replace it
	lstat     func(string) error // tests replace it
	told      map[string]bool    // pods without an owner that were logged
}

// NodePod is what is needed of a pod to decide on it.
type NodePod struct {
	Namespace, Name, UID string
	// Replaced: a controller makes a new pod when this one is gone. A bare
	// pod would be lost, and kubelet makes a static pod again itself.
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
	interval := d.Interval
	if interval <= 0 {
		interval = 10 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := d.look(ctx); err != nil {
				d.Logger.Printf("DeadFilesystemPods: %v", err)
			}
		}
	}
}

func (d *DeadFilesystemPods) look(ctx context.Context) error {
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
	dead := podsOnDeadFilesystems(string(raw), lstat)
	if len(dead) == 0 {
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
	var errs []error
	for _, pod := range pods {
		why, ok := dead[pod.UID]
		switch {
		case !ok || pod.Ending:
		case !pod.Replaced:
			if !d.told[pod.UID] {
				d.told[pod.UID] = true
				d.Logger.Printf("DeadFilesystemPods: pod %s/%s: %s; no controller would replace the pod: delete it and create it again", pod.Namespace, pod.Name, why)
			}
		default:
			if err := d.Pods.Delete(ctx, pod); err != nil {
				errs = append(errs, fmt.Errorf("delete pod %s/%s: %w", pod.Namespace, pod.Name, err))
				continue
			}
			d.Logger.Printf("DeadFilesystemPods: deleted pod %s/%s: %s; the new pod gets a new mount", pod.Namespace, pod.Name, why)
		}
	}
	return errors.Join(errs...)
}

// podsOnDeadFilesystems returns, per pod UID, why the filesystem of a volume
// of this driver that the pod has mounted is dead. Kubelet mounts a volume at
// plugins/kubernetes.io/csi/<driver>/<hash>/globalmount and binds that to
// pods/<uid>/volumes/kubernetes.io~csi/<pv>/mount.
func podsOnDeadFilesystems(mountinfo string, lstat func(string) error) map[string]string {
	const podVolume = "/volumes/kubernetes.io~csi/"
	type mount struct{ device, point string }
	var mounts []mount
	dead := map[string]string{} // by device number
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
		if why := deadFilesystem(m.point, strings.Split(f[5], ","), strings.Split(f[sep+3], ","), lstat); why != "" {
			dead[m.device] = why
		}
	}
	pods := map[string]string{}
	for _, m := range mounts {
		before, _, ok := strings.Cut(m.point, podVolume)
		if why := dead[m.device]; ok && why != "" {
			pods[before[strings.LastIndex(before, "/")+1:]] = why
		}
	}
	return pods
}

// deadFilesystem says why the filesystem mounted at point has stopped for
// good, or "". XFS shuts down: its root answers no lstat. ext4 goes read-only,
// the filesystem and not the mount: a mount that was asked to be read-only has
// both. Newer kernels leave it writable and say emergency_ro, or shutdown.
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
