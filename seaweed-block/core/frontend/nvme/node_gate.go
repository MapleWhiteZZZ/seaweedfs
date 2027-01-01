package nvme

import "github.com/seaweedfs/seaweed-block/core/nvmehost"

// nodeGate lets only the node in that blockmaster has recorded for the volume
// (CSI ControllerPublishVolume). A node that lost the volume keeps trying to
// connect again for minutes, and would write what it still has in memory over
// the data of the next node.
type nodeGate struct {
	// known: blockmaster has said what the record is. Before that nobody gets
	// in: this process may be new, and the volume already another node's.
	known bool
	// number of the record; 0: there is none, and every node gets in, one at a
	// time, as without a gate.
	number uint64
	node   string // "": no node has the volume
	host   nvmehost.Identity
}

// admits: the caller holds ctrlMu.
func (g *nodeGate) admits(hostNQN string, hostID [16]byte) bool {
	switch {
	case g == nil:
		return true
	case !g.known:
		return false
	case g.number == 0:
		return true
	}
	return g.node != "" && g.host.NQN == hostNQN && g.host.ID == uuidText(hostID)
}

// GateNodes closes the target until SetAttachment. Call it before Start.
func (t *Target) GateNodes() { t.nodes = &nodeGate{} }

// SetAttachment says which node has the volume: the record with that number, or
// number 0 for no record. From its return on no other node gets in. The login of
// another node is ended; its commands that run may still end after the return, and
// AttachmentInForce says when they have.
func (t *Target) SetAttachment(node string, number uint64) {
	t.ctrlMu.Lock()
	defer t.ctrlMu.Unlock()
	*t.nodes = nodeGate{known: true, number: number, node: node, host: nvmehost.OfNode(node)}
	for _, ctrl := range t.ctrls {
		if !ctrl.closing && !t.nodes.admits(ctrl.hostNQN, ctrl.hostID) {
			t.logger.Printf("nvme: volume %s: attachment %d, to node %q, ends the login of host=%q cntlid=%d", t.cfg.VolumeID, number, node, ctrl.hostNQN, ctrl.cntlID)
			ctrl.endLogin(nil)
		}
	}
}

// AttachmentInForce is the number of the record if no command of another node
// runs any more or ever will, else 0.
func (t *Target) AttachmentInForce() uint64 {
	t.ctrlMu.Lock()
	defer t.ctrlMu.Unlock()
	for _, ctrl := range t.ctrls { // one is here until its last command has ended
		if !t.nodes.admits(ctrl.hostNQN, ctrl.hostID) {
			return 0
		}
	}
	return t.nodes.number
}
