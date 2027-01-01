package master

import (
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	"github.com/seaweedfs/seaweed-block/core/statelog"
)

// Blockmasters that share their state (--peers) have only what goes through
// statelog: each change of a file of the stores must, before it is made.
func TestEveryChangeOfTheStoresGoesThroughTheStateLog(t *testing.T) {
	dir := t.TempDir()
	logged := map[string]string{}
	var calls int
	statelog.Use(func(changes map[string][]byte) {
		calls++
		for path, content := range changes {
			have, err := os.ReadFile(path)
			if had, ok := logged[path]; ok != (err == nil) || string(have) != had {
				t.Errorf("%s is %q on disk before its change, and %q in the log (%v)", path, have, had, err)
			}
			if content == nil {
				delete(logged, path)
			} else {
				logged[path] = string(content)
			}
		}
	})
	t.Cleanup(func() { statelog.Use(nil) })
	// step is one operation: it must change the files, and the log alike.
	step := func(what string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if calls == 0 {
			t.Fatalf("%s: nothing in the log", what)
		}
		calls = 0
		files := map[string]string{}
		if err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || strings.HasPrefix(d.Name(), ".") {
				return err
			}
			raw, err := os.ReadFile(path)
			files[path] = string(raw)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if !maps.Equal(files, logged) {
			t.Fatalf("%s: on disk %v\nin the log %v", what, files, logged)
		}
	}

	store, err := authority.NewFileAuthorityStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	step("authority record", store.Put(authority.DurableRecord{VolumeID: "v1", ReplicaID: "r1", Epoch: 1}))
	step("authority record again", store.Put(authority.DurableRecord{VolumeID: "v1", ReplicaID: "r2", Epoch: 2}))
	step("lost range", store.PutWorkspaceLostRanges("v1", []authority.WorkspaceLostRange{{RequestID: "a", NewEpoch: 2, OldReplicaID: "r1", OldEpoch: 1}}))
	step("retire", store.RetireDeletedVolume("v1"))

	att, err := loadStoreAttestations(dir)
	if err != nil {
		t.Fatal(err)
	}
	_, err = att.finalize()
	step("format level", err)
	step("store attestations", att.open("v1", []string{"r1"}))

	s, err := openLifecycleStores(filepath.Join(dir, "lifecycle"))
	if err != nil {
		t.Fatal(err)
	}
	volume := lifecycle.VolumeSpec{VolumeID: "v1", SizeBytes: 1 << 20, ReplicationFactor: 1}
	_, err = s.Volumes.CreateVolume(volume)
	step("create volume", err)
	_, err = s.Volumes.AttachVolume("v1", "n1")
	step("attach volume", err)
	_, err = s.Volumes.DetachVolume("v1", "n1")
	step("detach volume", err)
	step("delete volume", s.Volumes.DeleteVolume("v1"))

	node := func(id string) lifecycle.NodeRegistration {
		return lifecycle.NodeRegistration{ServerID: id, DataAddr: "127.0.0.1:1", CtrlAddr: "127.0.0.1:2", Pools: []lifecycle.StoragePool{{PoolID: "p", TotalBytes: 1 << 30, FreeBytes: 1 << 30, BlockSize: 4096}}}
	}
	_, err = s.Nodes.RegisterNode(node("n1"))
	step("register node", err)
	step("import nodes", s.Nodes.ImportNodes([]lifecycle.NodeRegistration{node("n2"), node("n3")}))
	step("remove node", s.Nodes.RemoveNode("n1"))

	plan := func(id string) lifecycle.PlacementPlan {
		return lifecycle.PlacementPlan{VolumeID: id, DesiredRF: 1, Candidates: []lifecycle.PlacementCandidate{{VolumeID: id, ServerID: "n2", PoolID: "p", Source: lifecycle.PlacementSourceBlankPool}}}
	}
	_, err = s.Placements.ApplyPlan(plan("v1"))
	step("place", err)
	step("import placements", s.Placements.ImportPlans([]lifecycle.PlacementPlan{plan("v2"), plan("v3")}))
	step("delete placement", s.Placements.DeletePlacement("v1"))

	_, err = s.Deletions.Admit("v1", "token")
	step("deletion reservation", err)
	step("workspace binding", s.WorkspaceBindings.Register(lifecycle.WorkspaceBinding{VolumeID: "v1", ServerID: "n2", DataAddr: "127.0.0.1:1", CtrlAddr: "127.0.0.1:2"}))
}
