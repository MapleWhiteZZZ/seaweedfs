package csi

import (
	"context"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// attachMasterClient is a blockmaster's answer to the two attach calls.
type attachMasterClient struct {
	control.LifecycleServiceClient
	err   error
	calls []string
}

func (c *attachMasterClient) AttachVolume(_ context.Context, r *control.AttachVolumeRequest, _ ...grpc.CallOption) (*control.AttachVolumeResponse, error) {
	c.calls = append(c.calls, "attach "+r.GetVolumeId()+" "+r.GetNodeId())
	return &control.AttachVolumeResponse{}, c.err
}

func (c *attachMasterClient) DetachVolume(_ context.Context, r *control.DetachVolumeRequest, _ ...grpc.CallOption) (*control.DetachVolumeResponse, error) {
	c.calls = append(c.calls, "detach "+r.GetVolumeId()+" "+r.GetNodeId())
	return &control.DetachVolumeResponse{}, c.err
}

// A publish and an unpublish succeed only when blockmaster has recorded them. A
// blockmaster that does not know the calls keeps no record: then both succeed,
// as they did before.
func TestPublishAndUnpublishRecordTheNode(t *testing.T) {
	target := PublishTarget{VolumeID: "v1", Protocol: ProtocolNVMe, NVMeAddr: "192.0.2.1:4420", NQN: "nqn.x:v1"}
	for _, c := range []struct{ master, want codes.Code }{
		{codes.OK, codes.OK},
		{codes.Unimplemented, codes.OK},
		{codes.FailedPrecondition, codes.FailedPrecondition},
		{codes.Unavailable, codes.Unavailable},
	} {
		client := &attachMasterClient{err: status.Error(c.master, "answer")}
		s := NewControllerServer(&stubLookup{target: target})
		s.UseAttacher(NewControlLifecycleProvisioner(client))
		_, err := s.ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{VolumeId: "v1", NodeId: "node-a", VolumeCapability: testVolumeCapability()})
		if status.Code(err) != c.want {
			t.Errorf("blockmaster answers %v: publish %v; want %v", c.master, err, c.want)
		}
		_, err = s.ControllerUnpublishVolume(context.Background(), &csipb.ControllerUnpublishVolumeRequest{VolumeId: "v1", NodeId: "node-a"})
		if status.Code(err) != c.want {
			t.Errorf("blockmaster answers %v: unpublish %v; want %v", c.master, err, c.want)
		}
		if len(client.calls) != 2 || client.calls[0] != "attach v1 node-a" || client.calls[1] != "detach v1 node-a" {
			t.Errorf("blockmaster got %q", client.calls)
		}
	}
}

// A volume is recorded for one node only if it is asked for with the access mode
// that the driver supports, and only if there is a target to hand out.
func TestPublishRecordsNoNodeForOtherVolumes(t *testing.T) {
	client := &attachMasterClient{}
	readers := testVolumeCapability()
	readers.AccessMode.Mode = csipb.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY
	s := NewControllerServer(&stubLookup{target: PublishTarget{VolumeID: "v1", ISCSIAddr: "192.0.2.1:3260", IQN: "iqn.x:v1"}})
	s.UseAttacher(NewControlLifecycleProvisioner(client))
	if _, err := s.ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{VolumeId: "v1", NodeId: "node-a", VolumeCapability: readers}); err != nil {
		t.Fatalf("publish for several readers: %v", err)
	}
	s = NewControllerServer(&stubLookup{err: ErrPublishTargetNotFound})
	s.UseAttacher(NewControlLifecycleProvisioner(client))
	if _, err := s.ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{VolumeId: "v1", NodeId: "node-a", VolumeCapability: testVolumeCapability()}); status.Code(err) != codes.NotFound {
		t.Fatalf("publish without a target: %v; want NotFound", err)
	}
	if len(client.calls) != 0 {
		t.Fatalf("blockmaster got %q; want nothing", client.calls)
	}
}

func TestPublishAndUnpublishCheckTheirRequests(t *testing.T) {
	s := NewControllerServer(&stubLookup{})
	if _, err := s.ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{VolumeId: "v1", NodeId: "node-a"}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("publish without a capability: %v; want InvalidArgument", err)
	}
	if _, err := s.ControllerUnpublishVolume(context.Background(), &csipb.ControllerUnpublishVolumeRequest{NodeId: "node-a"}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("unpublish without a volume: %v; want InvalidArgument", err)
	}
}
