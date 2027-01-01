// Package nvmehost has the NVMe host identity of a Kubernetes node. The CSI node
// plugin logs in with it, and the target knows the node by it.
package nvmehost

import (
	"crypto/sha256"
	"fmt"
)

// Identity is what a target tells hosts apart by. The kernel refuses one NQN with
// two identifiers and one identifier with two NQNs, so the two always go together.
type Identity struct {
	NQN string
	ID  string // a UUID
}

// OfNode derives the identity from the CSI node ID, so it is the node's own and
// outlives the plugin. It must not change with a release: a node that is
// connected would be another host to its volumes.
func OfNode(nodeID string) Identity {
	sum := sha256.Sum256([]byte("block.csi.seaweedfs.com/node/" + nodeID))
	u := sum[:16]
	u[6] = u[6]&0x0f | 0x80 // UUID version 8
	u[8] = u[8]&0x3f | 0x80 // RFC 9562 variant
	id := fmt.Sprintf("%x-%x-%x-%x-%x", u[:4], u[4:6], u[6:8], u[8:10], u[10:])
	return Identity{NQN: "nqn.2014-08.org.nvmexpress:uuid:" + id, ID: id}
}
