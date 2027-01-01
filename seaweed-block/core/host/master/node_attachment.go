package master

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// nodeAttachmentFile holds the node of every attached volume, in the authority
// store directory. It is replaced as a whole.
const nodeAttachmentFile = "node-attachments.json"

// nodeAttachment says which node of the CSI driver may use a volume. A volume
// without one was never attached by this driver: nothing is known of its node.
type nodeAttachment struct {
	Node string `json:"node"` // "" after a detach: no node
	// Number is the change that made this record. No two changes of this store
	// have the same number, also not those of a deleted volume and of a new one
	// with its name.
	Number uint64 `json:"number"`
}

type nodeAttachmentRecords struct {
	Last    uint64                    `json:"last"` // the last number given
	Volumes map[string]nodeAttachment `json:"volumes"`
}

// nodeAttachments is the master's record of the node that has each volume.
type nodeAttachments struct {
	mu   sync.Mutex
	dir  string // "": memory only
	last uint64
	vols map[string]nodeAttachment
}

// errAttachedElsewhere refuses an attach while another node has the volume.
var errAttachedElsewhere = errors.New("the volume is attached to another node")

func loadNodeAttachments(dir string) (*nodeAttachments, error) {
	a := &nodeAttachments{dir: dir, vols: map[string]nodeAttachment{}}
	if dir == "" {
		return a, nil
	}
	path := filepath.Join(dir, nodeAttachmentFile)
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return a, nil
	}
	if err != nil {
		return nil, fmt.Errorf("node attachments: %w", err)
	}
	var doc nodeAttachmentRecords
	if err := json.Unmarshal(b, &doc); err != nil {
		return nil, fmt.Errorf("node attachments %s: %w", path, err)
	}
	for volume, r := range doc.Volumes {
		if r.Number == 0 || r.Number > doc.Last {
			return nil, fmt.Errorf("node attachments %s: volume %q has number %d of %d", path, volume, r.Number, doc.Last)
		}
		a.vols[volume] = r
	}
	a.last = doc.Last
	return a, nil
}

// attach gives the volume to node, if no other node has it.
func (a *nodeAttachments) attach(volume, node string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	switch r := a.vols[volume]; r.Node {
	case node:
		return nil
	case "":
		return a.setLocked(volume, node)
	default:
		return fmt.Errorf("%w: volume %q is attached to node %q, which must be detached first", errAttachedElsewhere, volume, r.Node)
	}
}

// detach takes the volume from node, or from any node if node is "".
func (a *nodeAttachments) detach(volume, node string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if r := a.vols[volume]; r.Node == "" || node != "" && node != r.Node {
		return nil
	}
	return a.setLocked(volume, "")
}

func (a *nodeAttachments) setLocked(volume, node string) error {
	next := nodeAttachment{Node: node, Number: a.last + 1}
	if err := a.storeLocked(next.Number, volume, &next); err != nil {
		return err
	}
	a.last, a.vols[volume] = next.Number, next
	return nil
}

// forget drops the record of a deleted volume.
func (a *nodeAttachments) forget(volume string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, had := a.vols[volume]; !had {
		return nil
	}
	if err := a.storeLocked(a.last, volume, nil); err != nil {
		return err
	}
	delete(a.vols, volume)
	return nil
}

// storeLocked writes the records with that of volume replaced, or without it if
// r is nil. After an error the caller keeps the old record in memory: whichever
// of the two the disk has, the caller's retry writes the file again.
func (a *nodeAttachments) storeLocked(last uint64, volume string, r *nodeAttachment) error {
	if a.dir == "" {
		return nil
	}
	doc := nodeAttachmentRecords{Last: last, Volumes: make(map[string]nodeAttachment, len(a.vols)+1)}
	for k, v := range a.vols {
		doc.Volumes[k] = v
	}
	if r == nil {
		delete(doc.Volumes, volume)
	} else {
		doc.Volumes[volume] = *r
	}
	b, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	return lifecycle.WriteRecordFile(a.dir, nodeAttachmentFile, b)
}

// AttachVolume records the node that may use the volume.
func (s *services) AttachVolume(ctx context.Context, req *control.AttachVolumeRequest) (*control.AttachVolumeResponse, error) {
	volume, node := req.GetVolumeId(), req.GetNodeId()
	if volume == "" || node == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id and node_id are required")
	}
	// A delete forgets the record under the same lock.
	s.host.workspaceMu.Lock()
	defer s.host.workspaceMu.Unlock()
	if line, ok := s.host.Publisher().VolumeAuthorityLine(volume); !ok || !line.Assigned {
		return nil, status.Errorf(codes.NotFound, "volume %q has no primary", volume)
	}
	err := s.host.nodes.attach(volume, node)
	if errors.Is(err, errAttachedElsewhere) {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "attach volume %q to node %q: %v", volume, node, err)
	}
	return &control.AttachVolumeResponse{}, nil
}

// DetachVolume takes the volume from the node.
func (s *services) DetachVolume(ctx context.Context, req *control.DetachVolumeRequest) (*control.DetachVolumeResponse, error) {
	volume, node := req.GetVolumeId(), req.GetNodeId()
	if volume == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id is required")
	}
	if err := s.host.nodes.detach(volume, node); err != nil {
		return nil, status.Errorf(codes.Unavailable, "detach volume %q from node %q: %v", volume, node, err)
	}
	return &control.DetachVolumeResponse{}, nil
}
