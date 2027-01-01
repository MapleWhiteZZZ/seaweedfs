package nvme_test

import (
	"encoding/hex"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/core/nvmehost"
)

// statusNotItsNode is Connect: Invalid Host (84h), no Do Not Retry.
const statusNotItsNode = 0x0308

// gateRig is a target that lets only the node in that has the volume.
type gateRig struct{ *oneHostRig }

func newGateRig(t *testing.T) gateRig {
	return gateRig{newOneHostRig(t, func(target *nvme.Target) { target.GateNodes() })}
}

// connectNode sends the Connect of a node as the CSI node plugin logs in.
func (r gateRig) connectNode(node string, qid, cntlID uint16) *queue {
	r.t.Helper()
	host := nvmehost.OfNode(node)
	var id [16]byte
	if b, err := hex.DecodeString(strings.ReplaceAll(host.ID, "-", "")); err != nil || copy(id[:], b) != len(id) {
		r.t.Fatalf("host identifier %q: %v", host.ID, err)
	}
	q := r.dial()
	q.connectFull(host.NQN, id, qid, cntlID)
	return q
}

// attached logs node in and returns its admin and its data queue.
func (r gateRig) attached(node string) (admin, data *queue) {
	r.t.Helper()
	admin = r.connectNode(node, 0, 0xffff)
	a := admin.must("admin connect of " + node)
	if !a.success() {
		r.t.Fatalf("admin connect of %s: %v; want success", node, a)
	}
	data = r.connectNode(node, 1, uint16(a.resp.DW0))
	if a := data.must("data connect of " + node); !a.success() {
		r.t.Fatalf("data connect of %s: %v; want success", node, a)
	}
	return admin, data
}

func (r gateRig) mustRefuse(when, node string) {
	r.t.Helper()
	if a := r.connectNode(node, 0, 0xffff).must(when); !a.is(statusNotItsNode) {
		r.t.Fatalf("%s: the connect of %s got %v; want 0x%04x", when, node, a, statusNotItsNode)
	}
}

func (r gateRig) mustBeInForce(when string, want uint64) {
	r.t.Helper()
	r.settle()
	if got := r.target.AttachmentInForce(); got != want {
		r.t.Fatalf("%s: attachment %d is in force; want %d", when, got, want)
	}
}

// The node that lost the volume never gets in again, whether the next node is
// connected or not. This is what its kernel tries for minutes.
func TestOnlyTheNodeThatHasTheVolumeGetsIn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newGateRig(t)
		r.mustRefuse("before the first word of blockmaster", "node-a")
		r.mustBeInForce("before the first word of blockmaster", 0)

		r.target.SetAttachment("node-a", 1)
		r.mustBeInForce("node-a has the volume", 1)
		r.mustRefuse("node-a has the volume", "node-b")
		q := r.dial()
		q.connectAs(nvmehost.OfNode("node-a").NQN, 1, 0, 0xffff)
		if a := q.must("the name of node-a with another identifier"); !a.is(statusNotItsNode) {
			t.Fatalf("the name of node-a with another identifier got %v; want 0x%04x", a, statusNotItsNode)
		}
		_, data := r.attached("node-a")
		r.mustWrite(data, 1, 'a')
		r.target.SetAttachment("node-a", 1)
		r.mustWrite(data, 2, 'a') // a repeated record ends nothing

		r.target.SetAttachment("", 2)
		data.mustEnd("the data queue of node-a after the detach")
		r.mustBeInForce("no node has the volume", 2)
		r.mustRefuse("no node has the volume", "node-a")
		r.mustRefuse("no node has the volume", "node-b")
		r.mustRefuse("no node has the volume", "") // nor one without a name

		r.target.SetAttachment("node-b", 3)
		r.mustRefuse("node-b is not connected yet", "node-a")
		admin, data := r.attached("node-b")
		r.mustWrite(data, 1, 'b')
		r.mustRefuse("node-b is connected", "node-a")
		_, _ = admin.conn.Close(), data.conn.Close()
		r.settle()
		r.mustRefuse("the connection of node-b is cut", "node-a")
		_, data = r.attached("node-b")
		r.mustWrite(data, 2, 'b')
	})
}

// Without a record every node gets in, one at a time, as before there were any;
// the first record ends the login of a node that it does not name.
func TestWithoutAnAttachmentEveryNodeGetsIn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newGateRig(t)
		r.target.SetAttachment("", 0)
		admin, data := r.attached("node-a")
		r.mustWrite(data, 1, 'a')
		if a := r.connectNode("node-b", 0, 0xffff).must("a second node"); !a.is(statusBusy) {
			t.Fatalf("a second node got %v; want busy", a)
		}
		_, _ = admin.conn.Close(), data.conn.Close()
		r.settle()
		_, data = r.attached("node-b")
		r.target.SetAttachment("node-a", 7)
		data.mustEnd("the data queue of node-b, which the record does not name")
		r.mustBeInForce("node-a has the volume", 7)
		r.attached("node-a")
	})
}

// A write of the old node that runs when the volume is taken from it ends before
// the record counts as in force, and before the next node gets in.
func TestAnAttachmentIsInForceAfterTheLastWriteOfTheNodeBefore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newGateRig(t)
		release := sync.OnceFunc(func() { close(r.store.release) })
		r.store.holdLBA, r.store.release = 7, make(chan struct{})
		t.Cleanup(release)
		r.target.SetAttachment("node-a", 1)
		_, data := r.attached("node-a")
		data.write(7, 'a')
		r.settle()
		if r.store.held() != 1 {
			t.Fatalf("%d writes are inside the store, want the held one", r.store.held())
		}
		r.target.SetAttachment("node-b", 3)
		r.mustBeInForce("a write of node-a is still inside the store", 0)
		if a := r.connectNode("node-b", 0, 0xffff).must("node-b during that write"); a.success() {
			t.Fatal("node-b got in while a write of node-a was still inside the store")
		}
		release()
		r.mustBeInForce("the write of node-a has ended", 3)
		_, data = r.attached("node-b")
		r.mustWrite(data, 7, 'b')
		if w := r.store.writes(); len(w) != 2 || w[1] != writeName(7, 'b') {
			t.Fatalf("the store has %v; want the write of node-a first and that of node-b last", w)
		}
	})
}
