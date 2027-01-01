package csi

// The node part of csi-sanity: this driver's own services, volumes whose targets are
// in this process, and real mounts. Put into core/csi by -overlay, as seq_test.go.

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// seqVolumes is the master that csi-sanity's volumes come from.
type seqVolumes struct {
	t     *testing.T
	proto string
	mu    sync.Mutex
	port  int
	of    map[string]*volume
}

func (b *seqVolumes) CreateVolume(_ context.Context, spec VolumeSpec) (VolumeSpec, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.of[spec.VolumeID] == nil {
		b.port++
		v := &volume{t: b.t, began: time.Now(), name: spec.VolumeID, proto: b.proto, disk: &memDisk{b: make([]byte, spec.SizeBytes)}}
		v.aim(b.port)
		if err := v.open(); err != nil {
			return VolumeSpec{}, err
		}
		b.of[spec.VolumeID] = v
	}
	return spec, nil
}

func (b *seqVolumes) DeleteVolume(_ context.Context, id string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if v := b.of[id]; v != nil {
		v.server.Close()
		delete(b.of, id)
	}
	return nil
}

func (b *seqVolumes) LookupPublishTarget(_ context.Context, id, _ string) (PublishTarget, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	v := b.of[id]
	if v == nil {
		return PublishTarget{}, ErrPublishTargetNotFound
	}
	p := PublishTarget{VolumeID: id, ReplicaID: "r1", Epoch: 1, EndpointVersion: 1, Protocol: Protocol(b.proto)}
	if b.proto == "nvme" {
		p.FrontendTransport, p.NVMeAddr, p.NQN, p.NSID = FrontendTransportTCP, v.addr, v.target, 1
	} else {
		p.ISCSIAddr, p.IQN = v.addr, v.target
	}
	return p, nil
}

func TestSeqSanity(t *testing.T) {
	root := os.Getenv("SWB_SEQ")
	if root == "" {
		t.Skip("only in a VM")
	}
	protos(t, func(t *testing.T, proto string) {
		dir, began := filepath.Join(root, "sanity-"+proto), time.Now()
		for _, d := range []string{dir, dir + "/state"} {
			if err := os.MkdirAll(d, 0o750); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(dir+"/params.yaml", []byte("replicationFactor: \"1\"\nprotocol: "+proto+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		b := &seqVolumes{t: t, proto: proto, port: 24700, of: map[string]*volume{}}
		// csi-sanity makes each call once. kubelet makes one that fails again, and so does this.
		again := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, call grpc.UnaryHandler) (any, error) {
			for i, first := 1, time.Now(); ; i++ {
				resp, err := call(ctx, req)
				retry := false
				switch status.Code(err) {
				case codes.Internal, codes.Unavailable, codes.DeadlineExceeded, codes.Aborted, codes.Unknown:
					retry = time.Since(first) < 3*time.Minute
				}
				if err != nil || i > 1 {
					fmt.Printf("[%4.0f s] %s, call %d: %.300v\n", time.Since(began).Seconds(), path.Base(info.FullMethod), i, err)
				}
				if !retry {
					return resp, err
				}
				time.Sleep(2 * time.Second)
			}
		}
		s := grpc.NewServer(grpc.UnaryInterceptor(again))
		csipb.RegisterIdentityServer(s, NewIdentityServer())
		csipb.RegisterControllerServer(s, NewControllerServerWithProvisioner(b, b))
		csipb.RegisterNodeServer(s, NewDefaultNodeServerWithState("n1", "iqn.2026-05.io.seaweedfs", "nqn.2026-05.io.seaweedfs", dir+"/state", b, nil))
		l, err := net.Listen("unix", dir+"/csi.sock")
		if err != nil {
			t.Fatal(err)
		}
		go func() { _ = s.Serve(l) }()
		defer s.Stop()
		c := exec.Command(root+"/csi-sanity", "-csi.endpoint=unix://"+dir+"/csi.sock", "-csi.mountdir="+dir+"/mount", "-csi.stagingdir="+dir+"/staging",
			"-csi.testvolumeparameters="+dir+"/params.yaml", "-csi.testvolumesize=67108864",
			"-ginkgo.no-color", "-ginkgo.timeout=30m", "-ginkgo.focus=Node Service", "-ginkgo.skip=Controller Service|GroupController")
		c.Dir, c.Env = dir, append(os.Environ(), "HOME="+dir)
		raw, err := c.CombinedOutput()
		out := string(raw)
		fmt.Printf("== csi-sanity %s: %v after %.0f s, %d volumes left\n", proto, err, time.Since(began).Seconds(), len(b.of))
		for _, l := range regexp.MustCompile(`(?m)^\s*(\[FAIL\]|Ran |SUCCESS|FAIL!).*$`).FindAllString(out, -1) {
			fmt.Println(strings.TrimSpace(l))
		}
		// Why each one failed.
		for _, block := range regexp.MustCompile(`\n-{20,}\n`).Split(out, -1) {
			i := strings.Index(block, "• [FAILED]")
			if i < 0 {
				continue
			}
			var said []string
			for _, l := range strings.Split(block[i:], "\n") {
				if l = strings.TrimSpace(l); l != "" && !strings.HasPrefix(l, "/") && !strings.HasPrefix(l, "STEP") && !strings.HasPrefix(l, ">") && !strings.HasPrefix(l, "<") {
					said = append(said, l)
				}
			}
			fmt.Printf("%.900s\n", strings.Join(said, " "))
		}
		if err != nil {
			t.Error(err)
		}
	})
}
