package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/host/master"
	"github.com/seaweedfs/seaweed-block/core/launcher"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// launcherLeavesUnknownVolumes runs launcher passes for a master on an older
// copy of its store: it has pvc-a, with replica r1, and not pvc-b, which was
// created later. Kubernetes has the replicas of both, an old one of pvc-a, and
// one of a volume whose deletion is in the store. pvc-b may be in use: its
// replicas go only when somebody deletes it.
func launcherLeavesUnknownVolumes(t *testing.T, h *master.Host, f flags) {
	t.Helper()
	type replica struct{ volume, id string }
	running := map[string]replica{}
	for _, r := range []replica{{"pvc-a", "r1"}, {"pvc-a", "r9"}, {"pvc-b", "r1"}, {"pvc-b", "r2"}, {"pvc-deleted", "r1"}} {
		running["sw-blockvolume-"+r.volume+"-"+r.id] = r
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.Method {
		case http.MethodGet:
			items := []map[string]any{}
			for name, r := range running {
				items = append(items, map[string]any{"metadata": map[string]any{"name": name, "namespace": f.launcherNamespace, "labels": map[string]string{
					launcher.LabelApp: launcher.AppBlockVolume, launcher.LabelVolume: r.volume, launcher.LabelReplica: r.id}}})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
		case http.MethodDelete:
			delete(running, path.Base(req.URL.Path))
		default:
			t.Errorf("%s %s: the replica that is wanted runs", req.Method, req.URL)
		}
	}))
	defer server.Close()
	newDeploymentClient = func() (*launcher.KubernetesDeploymentClient, error) {
		return launcher.NewKubernetesDeploymentClient(launcher.KubernetesDeploymentClientConfig{BaseURL: server.URL}), nil
	}
	defer func() { newDeploymentClient = launcher.NewInClusterDeploymentClient }()
	f.launcherManifestDir, f.launcherKubernetesApply = "", true
	pass := func(want ...replica) {
		t.Helper()
		if err := runLifecycleLauncherTick(h, f); err != nil {
			t.Fatal(err)
		}
		var left []replica
		for _, r := range running {
			left = append(left, r)
		}
		slices.SortFunc(left, func(a, b replica) int { return slices.Compare([]string{a.volume, a.id}, []string{b.volume, b.id}) })
		if !reflect.DeepEqual(left, want) {
			t.Fatalf("replicas after the pass: %v, want %v", left, want)
		}
	}

	if _, err := h.Lifecycle().Deletions.Admit("pvc-deleted", "d1"); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		pass(replica{"pvc-a", "r1"}, replica{"pvc-b", "r1"}, replica{"pvc-b", "r2"})
	}
	ctx, cancel := waits.Deadline(t, context.Background(), 10*time.Second)
	defer cancel()
	_, _, lifecycle := importedVolumeClients(t, &clusterImportProcess{addr: h.Addr()})
	if _, err := lifecycle.DeleteVolume(ctx, &control.DeleteVolumeRequest{VolumeId: "pvc-b"}); err != nil {
		t.Fatal(err)
	}
	pass(replica{"pvc-a", "r1"})
}
