package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweed-block/core/peers"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
	"github.com/seaweedfs/seaweed-block/internal/weedtest"
)

// TestPeerProcess is blockmaster in a process of its own.
func TestPeerProcess(t *testing.T) {
	args := os.Getenv("BLOCKMASTER_PEER_ARGS")
	if args == "" {
		t.Skip("subprocess helper")
	}
	f, err := parseFlags(strings.Split(args, "\n"))
	if err != nil {
		t.Fatal(err)
	}
	os.Exit(runWithPeers(f))
}

type peerProcess struct {
	t      *testing.T
	args   []string
	listen string
	log    string
	cmd    *exec.Cmd
}

func (p *peerProcess) start() {
	p.t.Helper()
	log, err := os.OpenFile(p.log, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		p.t.Fatal(err)
	}
	defer log.Close()
	p.cmd = exec.Command(os.Args[0], "-test.run=^TestPeerProcess$")
	p.cmd.Env = append(os.Environ(), "BLOCKMASTER_PEER_ARGS="+strings.Join(p.args, "\n"))
	p.cmd.Stdout, p.cmd.Stderr = log, log
	if err := p.cmd.Start(); err != nil {
		p.t.Fatal(err)
	}
}

func (p *peerProcess) end(s os.Signal) int {
	_ = p.cmd.Process.Signal(s)
	_ = p.cmd.Wait()
	return p.cmd.ProcessState.ExitCode()
}

func (p *peerProcess) says(what string) bool {
	raw, _ := os.ReadFile(p.log)
	return strings.Contains(string(raw), what)
}

func (p *peerProcess) lifecycle() control.LifecycleServiceClient {
	c, err := grpc.NewClient(p.listen, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		p.t.Fatal(err)
	}
	p.t.Cleanup(func() { c.Close() })
	return control.NewLifecycleServiceClient(c)
}

// create retries until blockmaster, reached through p, has the volume.
func (p *peerProcess) create(id string, size uint64) {
	p.t.Helper()
	l := p.lifecycle()
	p.wait("create "+id, func(ctx context.Context) (bool, error) {
		ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		_, err := l.CreateVolume(ctx, &control.CreateVolumeRequest{VolumeId: id, SizeBytes: size, ReplicationFactor: 1})
		return err == nil, err
	})
}

func (p *peerProcess) wait(what string, ok func(context.Context) (bool, error)) {
	p.t.Helper()
	ctx, cancel := context.WithTimeout(p.t.Context(), 30*time.Second)
	defer cancel()
	if err := waits.Poll(ctx, what, 20*time.Millisecond, ok); err != nil {
		p.t.Fatalf("%v\n%s", err, read(p.t, p))
	}
}

func freePort(t *testing.T) string {
	t.Helper()
	for {
		l := waits.Listen(t)
		_ = l.Close()
		if a := l.Addr().(*net.TCPAddr); weedtest.Claim(a.Port) {
			return a.String()
		}
	}
}

// Three blockmasters, one of them killed at a time: what the one before has
// answered is there, through the address of any of them.
func TestAnotherBlockmasterTakesOver(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("signals")
	}
	var addrs []string
	for range 3 {
		addrs = append(addrs, freePort(t))
	}
	all := make([]*peerProcess, 3)
	for i := range all {
		root := t.TempDir()
		p := &peerProcess{t: t, listen: freePort(t), log: filepath.Join(root, "log")}
		p.args = []string{"--authority-store", filepath.Join(root, "authority"), "--lifecycle-store", filepath.Join(root, "lifecycle"), "--listen", p.listen,
			"--expected-slots-per-volume", "1", "--lifecycle-product-loop-interval", "50ms",
			"--peers", strings.Join(addrs, ","), "--peer-self", addrs[i], "--peer-dir", filepath.Join(root, "peer")}
		all[i] = p
		p.start()
		t.Cleanup(func() { p.end(os.Kill) })
	}
	all[1].create("v0", 1<<20)
	all[0].wait("the others join", func(context.Context) (bool, error) {
		return all[0].says(addrs[1]+" joined") && all[0].says(addrs[2]+" joined"), nil
	})
	lead := all[0]
	for i, signal := range []os.Signal{os.Kill, syscall.SIGTERM} {
		leads := strings.Count(read(t, all...), "this host leads")
		start := time.Now()
		if code := lead.end(signal); signal == syscall.SIGTERM && code != 0 {
			t.Fatalf("exit %d after SIGTERM:\n%s", code, read(t, lead))
		}
		others := slices.DeleteFunc(slices.Clone(all), func(p *peerProcess) bool { return p == lead })
		// The same request with another size is refused when the volume is
		// there, and would make it when it is not.
		others[0].create(fmt.Sprint("v", i+1), 1<<20)
		t.Logf("blockmaster answers %s after %v", time.Since(start).Round(time.Millisecond), signal)
		if n := strings.Count(read(t, all...), "this host leads"); n != leads+1 {
			t.Fatalf("%d new leaders, want one", n-leads)
		}
		for v := range i + 1 {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			_, err := others[1].lifecycle().CreateVolume(ctx, &control.CreateVolumeRequest{VolumeId: fmt.Sprint("v", v), SizeBytes: 1 << 21, ReplicationFactor: 1})
			cancel()
			if err == nil || !strings.Contains(err.Error(), "AlreadyExists") {
				t.Fatalf("v%d is gone: %v", v, err)
			}
		}
		old := lead
		for _, p := range others {
			if strings.Count(read(t, p), "this host leads") > 0 {
				lead = p
			}
		}
		old.start()
	}
	// A blockmaster on the files of a peer, without the others, would decide
	// on what they have changed since.
	p := all[0]
	p.end(os.Kill)
	p.args = p.args[:len(p.args)-6]
	p.start()
	_ = p.cmd.Wait()
	if code := p.cmd.ProcessState.ExitCode(); code != 78 || !p.says("reason=state_kept_by_peers") || !p.says(peers.MarkerFile) {
		t.Fatalf("without --peers: exit %d\n%s", code, read(t, p))
	}
}

func read(t *testing.T, ps ...*peerProcess) string {
	t.Helper()
	var b strings.Builder
	for _, p := range ps {
		raw, err := os.ReadFile(p.log)
		if err != nil {
			t.Fatal(err)
		}
		b.Write(raw)
	}
	return b.String()
}

func TestPeerFlags(t *testing.T) {
	base := []string{"--authority-store", "a", "--listen", "127.0.0.1:9333"}
	group := []string{"--lifecycle-store", "l", "--peers", "127.0.0.1:1,127.0.0.1:2,127.0.0.1:3", "--peer-self", "127.0.0.1:1", "--peer-dir", "p"}
	for _, c := range []struct {
		args []string
		want string
	}{
		{group, ""},
		{[]string{"--peer-dir", "p"}, "need --peers"},
		{group[:6], "needs --peer-dir"},
		{slices.Delete(slices.Clone(group), 4, 6), "has the addresses of 3 of --peers"},
		{[]string{"--lifecycle-store", "l", "--peers", "192.0.2.1:1,192.0.2.2:1,192.0.2.3:1", "--peer-dir", "p"}, "has the addresses of 0 of --peers"},
		{group[2:], "needs --lifecycle-store"},
		{append(slices.Clone(group), "--workspace-rpc", "--chunk-filer", "f:1", "--chunk-path", "/b"), "cannot be combined with --workspace-rpc"},
		{append(slices.Clone(group), "--listen", net.JoinHostPort("127.0.0.1", "0")), "needs a --listen with a port"},
		{append(slices.Clone(group), "--peer-self", "192.0.2.1:1"), "need mutual TLS"},
	} {
		_, err := parseFlags(append(slices.Clone(base), c.args...))
		if c.want == "" && err != nil || c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)) {
			t.Errorf("%v: %v, want %q", c.args, err, c.want)
		}
	}
	f, err := parseFlags(append(slices.Clone(base), "--lifecycle-store", "l", "--peers", "192.0.2.1:1,127.0.0.1:2,192.0.2.3:1", "--peer-dir", "p"))
	if err != nil || f.peerSelf != "127.0.0.1:2" {
		t.Errorf("this host is %q of the peers, want the one on loopback (%v)", f.peerSelf, err)
	}
	for listen, want := range map[string]string{"0.0.0.0:9333": "192.0.2.1:9333", ":9333": "192.0.2.1:9333", "[::]:9333": "192.0.2.1:9333", "192.0.2.9:1": "192.0.2.9:1"} {
		if have := (flags{listen: listen, peerSelf: "192.0.2.1:9334"}).serveAddr(); have != want {
			t.Errorf("--listen %s: the others reach it at %s, want %s", listen, have, want)
		}
	}
}
