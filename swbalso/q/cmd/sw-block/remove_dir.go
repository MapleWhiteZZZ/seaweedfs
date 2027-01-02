package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/ops"
)

const removeDirUsage = "sw-block remove-dir --base <mounted dir> --path <dir> --volume-id <id> [--wait]"

// runRemoveDir removes the directory of a replica whose volume is deleted, for
// the pod that takes the place of that replica on its node.
func runRemoveDir(ctx context.Context, args []string, stderr io.Writer) int {
	fs := flag.NewFlagSet("sw-block remove-dir", flag.ContinueOnError)
	fs.SetOutput(stderr)
	base := fs.String("base", "", "the mounted directory; it must be there")
	path := fs.String("path", "", "the directory to remove, at least two names below --base. That it is not there is no error")
	volume := fs.String("volume-id", "", "the volume; the call is refused while a blockvolume of it runs on this host")
	lockDir := fs.String("lock-dir", durable.HostVolumeLockDir, "where a blockvolume has its lock on this host")
	wait := fs.Bool("wait", false, "wait for the end of the pod afterwards, as its container must")
	if err := fs.Parse(args); err != nil {
		return ops.VolumeStatusExitInvalid
	}
	err := plainBelow(*base, *path)
	name := strings.TrimPrefix(*path, *base+"/")
	switch {
	case fs.NArg() != 0:
		err = fmt.Errorf("unexpected args %s", strings.Join(fs.Args(), " "))
	case err == nil && (*path == *base || !strings.Contains(name, "/")):
		err = fmt.Errorf("%q has the volumes of more than one replica", *path)
	case err == nil && *volume == "":
		err = errors.New("--volume-id is required")
	}
	if err != nil {
		fmt.Fprintf(stderr, "sw-block remove-dir: %v\nusage: %s\n", err, removeDirUsage)
		return ops.VolumeStatusExitInvalid
	}
	hold := &durable.HostHold{}
	if err := hold.Take(*lockDir, *volume); err != nil {
		fmt.Fprintf(stderr, "sw-block remove-dir: %v\n", err)
		return 1
	}
	defer hold.End()
	if err := removeBelow(*base, name); err != nil {
		fmt.Fprintf(stderr, "sw-block remove-dir: %s: %v\n", *path, err)
		return 1
	}
	fmt.Fprintf(stderr, "sw-block remove-dir: %s is gone\n", *path)
	if *wait {
		<-ctx.Done()
	}
	return ops.VolumeStatusExitOK
}

// removeBelow removes the directory name below base. It takes the name away
// first: what is left when it is cut short is no directory of a replica, and
// the next call goes on with it. A link is not followed.
func removeBelow(base, name string) error {
	root, err := os.OpenRoot(base)
	if err != nil {
		return err
	}
	defer root.Close()
	for way := name; way != "."; way = filepath.Dir(way) {
		info, err := root.Lstat(way)
		if err == nil && !info.IsDir() {
			err = fmt.Errorf("%s is not a directory (%s); a link is not followed", way, info.Mode().Type())
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	gone := name + ".deleted"
	if err := root.RemoveAll(gone); err != nil {
		return err
	}
	if err := root.Rename(name, gone); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	if err := root.RemoveAll(gone); err != nil {
		return err
	}
	parent, err := root.Open(filepath.Dir(name))
	if err != nil {
		return err
	}
	defer parent.Close()
	return parent.Sync()
}
