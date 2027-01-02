package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path"
	"reflect"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/host/master"
	"github.com/seaweedfs/seaweed-block/core/launcher"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	"gopkg.in/yaml.v3"
)

// launcherEndsADeletedVolume runs launcher passes over a deleted volume, with an
// API server that keeps its Deployment in the list until its pods are gone. That
// Deployment first removes the replica's directory. Only the pass that does not
// find it any more removes the records, however long no replica has reported. The
// Deployment of a volume that is not deleted is out of the list at once, and its
// directory stays.
func launcherEndsADeletedVolume(t *testing.T, h *master.Host, f flags) {
	t.Helper()
	const volume, name = "pvc-served", "sw-blockvolume-pvc-served-r1"
	const stale = "sw-blockvolume-pvc-served-r2" // of a replica that the volume no longer has
	deletes, deployments := []string(nil), map[string]map[string]any{stale: {
		"metadata": map[string]any{
			"name": stale, "namespace": f.launcherNamespace,
			"labels": map[string]string{launcher.LabelApp: launcher.AppBlockVolume, launcher.LabelVolume: volume, launcher.LabelReplica: "r2"},
		},
		"spec": map[string]any{"template": map[string]any{"spec": map[string]any{"volumes": []any{map[string]any{"name": "state", "hostPath": map[string]any{"path": "/data"}}}}}},
	}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch name := path.Base(r.URL.Path); r.Method {
		case http.MethodGet:
			items := []map[string]any{}
			for _, d := range deployments {
				items = append(items, d)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
		case http.MethodPatch:
			body, _ := io.ReadAll(r.Body)
			var d map[string]any
			if err := yaml.Unmarshal(body, &d); err != nil {
				t.Errorf("apply %s: %v", name, err)
			}
			if old := deployments[name]; old != nil {
				old["metadata"].(map[string]any)["annotations"] = d["metadata"].(map[string]any)["annotations"]
				return
			}
			deployments[name] = d
		case http.MethodDelete:
			deletes = append(deletes, name+"?"+r.URL.RawQuery)
			if r.URL.RawQuery == "" {
				delete(deployments, name)
				return
			}
			deployments[name]["metadata"].(map[string]any)["deletionTimestamp"] = "2026-01-01T00:00:00Z"
		}
	}))
	defer server.Close()
	newDeploymentClient = func() (*launcher.KubernetesDeploymentClient, error) {
		return launcher.NewKubernetesDeploymentClient(launcher.KubernetesDeploymentClientConfig{BaseURL: server.URL}), nil
	}
	defer func() { newDeploymentClient = launcher.NewInClusterDeploymentClient }()
	f.launcherManifestDir, f.launcherKubernetesApply, f.launcherStateHostPath = "", true, "/data"
	at := time.Now()
	pass := func(recorded bool) {
		t.Helper()
		at = at.Add(6 * time.Second) // 0.6 of the freshness window
		now := at
		h.ObservationHost().SetNowForTest(func() time.Time { return now })
		if err := runLifecycleLauncherTick(h, f); err != nil {
			t.Fatal(err)
		}
		if _, ok := h.Lifecycle().Volumes.GetVolume(volume); ok != recorded {
			t.Fatalf("Deployments %v: the volume is recorded: %t, want %t", deployments, ok, recorded)
		}
	}

	if _, err := h.Lifecycle().Volumes.CreateVolume(lifecycle.VolumeSpec{VolumeID: volume, SizeBytes: 1 << 20, ReplicationFactor: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.RunLifecycleProductTick(); err != nil {
		t.Fatal(err)
	}
	pass(true)
	if deployments[name] == nil {
		t.Fatalf("no Deployment %s: %v", name, deployments)
	}
	if err := h.VolumeDeleteAuthority(volume, "delete").Reserve(context.Background()); err != nil {
		t.Fatal(err)
	}
	deleted := func(want ...string) {
		t.Helper()
		for range 6 {
			pass(true)
		}
		if !reflect.DeepEqual(deletes, want) {
			t.Fatalf("deletes %v, want %v", deletes, want)
		}
	}
	deleted(stale + "?")
	record, _ := h.Lifecycle().Volumes.GetVolume(volume)
	if want := map[string]any{"sw-block.seaweedfs.com/removes": "/var/lib/sw-block/r1/" + volume + "-" + record.Spec.LayoutID[:8]}; !reflect.DeepEqual(deployments[name]["metadata"].(map[string]any)["annotations"], want) {
		t.Fatalf("Deployment %v, want one with the annotation %v", deployments[name], want)
	}
	deployments[name]["status"] = map[string]any{"replicas": 1, "updatedReplicas": 1, "availableReplicas": 1} // its pod has done that
	deleted(stale+"?", name+"?propagationPolicy=Foreground")
	delete(deployments, name) // its pods are gone
	for range 4 {
		pass(true) // a second each, of half a window
	}
	pass(false)
}
