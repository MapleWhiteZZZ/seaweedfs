//go:build linux

package csi

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
)

const (
	followedIQN = "iqn.2026-05.example.v3:v1"
	followedNQN = "nqn.2026-05.io.seaweedfs:v1"
)

// followedStatus is the master's answer for a volume with an address of its
// own. The other replica's frontend comes first, and has the same names.
func followedStatus(protocol, addr string) *control.StatusResponse {
	front := func(replica, at string) *control.FrontendTarget {
		f := &control.FrontendTarget{Protocol: protocol, Addr: at, ReplicaId: replica, WriteThrough: true}
		if protocol == "nvme" {
			f.Nqn, f.Nsid = followedNQN, 1
		} else {
			f.Iqn = followedIQN
		}
		return f
	}
	return &control.StatusResponse{VolumeId: "v1", ReplicaId: "r2", Epoch: 5, EndpointVersion: 1, Assigned: true,
		Frontends: []*control.FrontendTarget{front("r1", "192.0.2.1:4420"), front("r2", "192.0.2.2:4420")},
		Service:   &control.VolumeService{Addr: addr}}
}

func TestAVolumeWithItsOwnAddressIsPublishedAtIt(t *testing.T) {
	const own = "192.0.2.77:4420"
	for protocol, want := range map[string]map[string]string{
		"nvme":  {"protocol": "nvme", "nvmeTransport": "tcp", "nvmeAddr": own, "nqn": followedNQN, "followsPrimary": "true"},
		"iscsi": {"protocol": "iscsi", "iscsiAddr": own, "iqn": followedIQN, "followsPrimary": "true"},
	} {
		// Two replicas serve the same names, and still this is one path.
		lookup := NewControlStatusLookupWithMultipath(&fakeEvidenceClient{resp: followedStatus(protocol, own)})
		resp, err := NewControllerServer(lookup).ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{
			VolumeId: "v1", NodeId: "node-a", VolumeContext: map[string]string{"replicationFactor": "3"}})
		if err != nil {
			t.Fatalf("%s: %v", protocol, err)
		}
		got := resp.GetPublishContext()
		if len(got) != len(want) {
			t.Errorf("%s: publish context %v, want %v", protocol, got, want)
		}
		for k, v := range want {
			if got[k] != v {
				t.Errorf("%s: %s = %q, want %q", protocol, k, got[k], v)
			}
		}
	}
}

// A host that connected to the primary's own address would stay behind at the
// next failover, and nothing would tell it.
func TestAVolumeIsNotPublishedBeforeItsAddressIsKnown(t *testing.T) {
	for name, status := range map[string]*control.StatusResponse{
		"no address yet":              followedStatus("nvme", ""),
		"the primary serves no hosts": {VolumeId: "v1", ReplicaId: "r3", Assigned: true, Frontends: followedStatus("nvme", "").Frontends, Service: &control.VolumeService{Addr: "192.0.2.77:4420"}},
	} {
		got, err := NewControlStatusLookup(&fakeEvidenceClient{resp: status}).LookupPublishTarget(context.Background(), "v1", "node-a")
		if !errors.Is(err, ErrPublishTargetNotFound) {
			t.Errorf("%s: published at %+v (%v)", name, got, err)
		}
	}
}

func TestNodeStageOfAVolumeThatFollowsItsPrimary(t *testing.T) {
	stage := func(t *testing.T, publish map[string]string) (*mockISCSIUtil, *mockNVMeUtil) {
		t.Helper()
		mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
		if _, err := newTestNodeWithNVMe(mi, mn, mm).NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
			VolumeId: "v1", StagingTargetPath: t.TempDir(), VolumeCapability: testVolumeCapability(),
			PublishContext: publish, VolumeContext: map[string]string{"replicationFactor": "3"},
		}); err != nil {
			t.Fatal(err)
		}
		return mi, mn
	}
	t.Run("iscsi", func(t *testing.T) {
		const own = "192.0.2.77:3260"
		mi, _ := stage(t, map[string]string{"protocol": "iscsi", "iscsiAddr": own, "iqn": followedIQN, "followsPrimary": "true"})
		add, login := slices.Index(mi.calls, "addnode:"+followedIQN+":"+own), slices.Index(mi.calls, "login:"+followedIQN+":"+own)
		if add < 0 || login < add || slices.Contains(mi.calls, "discovery:"+own) {
			t.Errorf("a target answers a discovery with its own address, so the login needs a record made for this one: %q", mi.calls)
		}
	})
	t.Run("nvme", func(t *testing.T) {
		const own = "192.0.2.77:4420"
		_, mn := stage(t, map[string]string{"protocol": "nvme", "nvmeAddr": own, "nqn": followedNQN, "followsPrimary": "true"})
		if !slices.Contains(mn.calls, "connect:"+own+":"+followedNQN) {
			t.Errorf("calls %q", mn.calls)
		}
	})
}

func TestAddNodeMakesARecordThatWaitsThroughAFailover(t *testing.T) {
	bin := t.TempDir()
	ran := filepath.Join(bin, "ran")
	if err := os.WriteFile(filepath.Join(bin, "iscsiadm"), []byte("#!/bin/sh\necho \"$@\" >> '"+ran+"'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin)
	if err := (&realISCSIUtil{}).AddNode(context.Background(), followedIQN, "192.0.2.77:3260"); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(ran)
	if err != nil {
		t.Fatal(err)
	}
	record := "-m node -T " + followedIQN + " -p 192.0.2.77:3260 "
	if want := record + "--op=new\n" + record + "--op=update -n node.startup -v manual\n" + record + "--op=update -n node.session.timeo.replacement_timeout -v 600\n"; string(raw) != want {
		t.Errorf("iscsiadm ran with\n%s\nwant\n%s", strings.TrimSpace(string(raw)), want)
	}
}
