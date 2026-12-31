//go:build linux

package main

import (
	"bytes"
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// removeDir runs the command for the volume v, with base/m as the mounted
// directory and base/locks as that of the locks.
func removeDir(ctx context.Context, base, path string, more ...string) (exit int, said string) {
	var stderr bytes.Buffer
	exit = runRemoveDir(ctx, append([]string{"--base", base + "/m", "--path", base + "/" + path, "--volume-id", "v", "--lock-dir", base + "/locks"}, more...), &stderr)
	return exit, stderr.String()
}

// replicaDirs makes the directories of two volumes and a file outside, which
// one directory has a link to.
func replicaDirs(t *testing.T) string {
	t.Helper()
	base := t.TempDir()
	must(t, os.MkdirAll(base+"/m/r1/v-1/sub", 0o700), os.MkdirAll(base+"/m/r1/v-2", 0o700), os.MkdirAll(base+"/outside", 0o700),
		os.WriteFile(base+"/m/r1/v-1/sub/f", []byte("x"), 0o400), os.WriteFile(base+"/m/r1/v-2/f", nil, 0o600), os.WriteFile(base+"/outside/f", nil, 0o600),
		os.Symlink(base+"/outside", base+"/m/r1/v-1/link"))
	return base
}

func TestRemoveDirRemovesOneDirectory(t *testing.T) {
	base := replicaDirs(t)
	keeps := facts(t, base+"/outside") + facts(t, base+"/m/r1/v-2")
	for i := range 3 {
		if i == 2 { // a call was cut short after it had taken the name away
			must(t, os.MkdirAll(base+"/m/r1/v-1.deleted/sub", 0o700), os.WriteFile(base+"/m/r1/v-1.deleted/sub/f", nil, 0o600))
		}
		if exit, said := removeDir(t.Context(), base, "m/r1/v-1"); exit != 0 {
			t.Fatalf("call %d: exit %d: %s", i+1, exit, said)
		}
		if left, err := os.ReadDir(base + "/m/r1"); err != nil || len(left) != 1 || left[0].Name() != "v-2" {
			t.Fatalf("after call %d there are %v, %v, want v-2", i+1, left, err)
		}
	}
	if got := facts(t, base+"/outside") + facts(t, base+"/m/r1/v-2"); got != keeps {
		t.Errorf("changed\n%sto\n%s", keeps, got)
	}
	if exit, said := removeDir(t.Context(), base, "m/r2/v-1"); exit != 0 {
		t.Errorf("a replica that never started: exit %d: %s", exit, said)
	}
}

func TestRemoveDirRefuses(t *testing.T) {
	base := replicaDirs(t)
	must(t, os.Symlink("r1", base+"/m/r3"), os.Symlink("v-1", base+"/m/r1/v-3"))
	running := &durable.HostHold{}
	must(t, running.Take(base+"/locks", "v"))
	refused := func(path string, exit int, why string) {
		t.Helper()
		before := facts(t, base+"/m")
		if got, said := removeDir(t.Context(), base, path); got != exit || !strings.Contains(said, why) {
			t.Errorf("%s: exit %d, %q; want exit %d and %q", path, got, said, exit, why)
		}
		if after := facts(t, base+"/m"); after != before {
			t.Errorf("%s: changed\n%sto\n%s", path, before, after)
		}
	}
	refused("m/r1/v-1", 1, "already has a live process")
	running.End()
	refused("m", 2, "more than one replica")
	refused("m/r1", 2, "more than one replica")
	refused("outside/f", 2, "is not below")
	refused("m/r1/../../outside", 2, "not a full, plain path")
	refused("m/r3/v-1", 1, "a link is not followed")
	refused("m/r1/v-3", 1, "a link is not followed")
	refused("m/r1/v-2/f", 1, "is not a directory")
}

// The container of a pod must not end by itself.
func TestRemoveDirWaits(t *testing.T) {
	base := replicaDirs(t)
	ctx, stop := context.WithCancel(t.Context())
	ended := make(chan int)
	go func() { exit, _ := removeDir(ctx, base, "m/r1/v-1", "--wait"); ended <- exit }()
	must(t, waits.Poll(t.Context(), "the directory is gone", time.Millisecond, func(context.Context) (bool, error) {
		_, err := os.Stat(base + "/m/r1/v-1")
		return os.IsNotExist(err), nil
	}))
	select {
	case exit := <-ended:
		t.Fatalf("it ended with exit %d", exit)
	default:
	}
	stop()
	if exit := <-ended; exit != 0 {
		t.Fatalf("exit %d", exit)
	}
}
