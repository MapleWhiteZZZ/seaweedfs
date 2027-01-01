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
// API server that keeps its Deployment in the list until its pods are gone. Only
// the pass that does not find it any more removes the records, however long no
// replica has reported. Any other Deployment is out of the list at once.
func launcherEndsADeletedVolume(t *testing.T, h *master.Host, f flags) {
	t.Helper()
	const volume, name = "pvc-served", "sw-blockvolume-pvc-served-r1"
	const stale = "sw-blockvolume-pvc-served-r2" // of a replica that the volume no longer has
	deletes, deployments := []string(nil), map[string]map[string]any{stale: {"metadata": map[string]any{
		"name": stale, "namespace": f.launcherNamespace,
		"labels": map[string]string{launcher.LabelApp: launcher.AppBlockVolume, launcher.LabelVolume: volume, launcher.LabelReplica: "r2"},
	}}}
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
	f.launcherManifestDir, f.launcherKubernetesApply = "", true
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
	for range 6 {
		pass(true)
	}
	if want := []string{stale + "?", name + "?propagationPolicy=Foreground"}; !reflect.DeepEqual(deletes, want) {
		t.Fatalf("deletes %v, want %v", deletes, want)
	}
	delete(deployments, name) // its pods are gone
	for range 4 {
		pass(true) // a second each, of half a window
	}
	pass(false)
}
