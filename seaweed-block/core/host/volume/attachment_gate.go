package volume

import (
	"sync"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
)

// AttachmentGate is a frontend that lets only the node in that has the volume
// (nvme.Target).
type AttachmentGate interface {
	// SetAttachment gives the record of blockmaster; number 0: there is none.
	SetAttachment(node string, number uint64)
	// AttachmentInForce is the number of the record once no command of another
	// node runs any more, else 0.
	AttachmentInForce() uint64
}

// attachmentState is the last record that blockmaster sent.
type attachmentState struct {
	mu     sync.Mutex
	known  bool
	node   string
	number uint64
	gate   AttachmentGate
	// changed asks for a heartbeat now.
	changed chan struct{}
}

// SetAttachmentGate gives the gate the record that is known, if any, and every
// later one.
func (h *Host) SetAttachmentGate(gate AttachmentGate) {
	a := &h.attachment
	a.mu.Lock()
	defer a.mu.Unlock()
	a.gate = gate
	if a.known {
		gate.SetAttachment(a.node, a.number)
	}
}

// noteAttachment takes the record of a fact, whichever replica the fact makes the
// primary: a replica knows the node before it becomes the primary. A record older
// than the one it has is not taken. Without a record (nil) every node gets in, as
// with a blockmaster that keeps none.
func (h *Host) noteAttachment(r *control.NodeAttachment) {
	a := &h.attachment
	a.mu.Lock()
	defer a.mu.Unlock()
	node, number := r.GetNodeId(), r.GetNumber()
	if a.known && (number == a.number || r != nil && number < a.number) {
		return
	}
	a.known, a.node, a.number = true, node, number
	if a.gate == nil {
		return
	}
	a.gate.SetAttachment(node, number)
	select {
	case a.changed <- struct{}{}:
	default: // one is asked for already
	}
}

// attachmentInForce is what a heartbeat reports: nil if the frontend does not go
// by the record.
func (h *Host) attachmentInForce() *uint64 {
	if !h.cfg.GatesAttachment {
		return nil
	}
	a := &h.attachment
	a.mu.Lock()
	defer a.mu.Unlock()
	number := uint64(0)
	if a.gate != nil {
		number = a.gate.AttachmentInForce()
	}
	return &number
}
