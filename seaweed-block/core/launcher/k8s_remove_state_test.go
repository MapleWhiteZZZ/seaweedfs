package launcher

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"gopkg.in/yaml.v3"
)

// mergePatch does to doc what an API server does with a merge patch (RFC 7386):
// it goes into objects, and anything else takes the place of the old value.
func mergePatch(doc, patch map[string]any) {
	for key, value := range patch {
		if into, ok := value.(map[string]any); ok {
			if old, ok := doc[key].(map[string]any); ok {
				mergePatch(old, into)
				continue
			}
		}
		doc[key] = value
	}
}

// The Deployment of a deleted volume's replica becomes one that removes the
// replica's directory: on the node that it is bound to, whatever taint the node
// got, and with nothing but that directory and the volume's lock. It is busy until
// a pod of the new kind has done that.
func TestRemoveStateTurnsTheDeploymentIntoOneThatRemovesTheDirectory(t *testing.T) {
	ctx := context.Background()
	plan := sampleWorkloadPlan()
	plan.LayoutID = "1234567890abcdef1234567890abcdef"
	deployed := func(stateHostPath string) (*KubernetesDeploymentClient, map[string]any, *int) {
		manifests, err := RenderBlockVolumeDeployments(plan, K8sRenderConfig{Namespace: "default", MasterAddr: "m:9333", MasterTLSSecretPrefix: "tls", Image: "sw-block:old", StateHostPathBase: stateHostPath})
		if err != nil {
			t.Fatal(err)
		}
		doc, patches := map[string]any{}, new(int)
		if err := yaml.Unmarshal(manifests[0].YAML, &doc); err != nil {
			t.Fatal(err)
		}
		doc["spec"].(map[string]any)["replicas"] = 0
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPatch {
				patch := map[string]any{}
				if err := json.NewDecoder(r.Body).Decode(&patch); err != nil || r.Header.Get("Content-Type") != "application/merge-patch+json" || r.URL.Path != "/apis/apps/v1/namespaces/default/deployments/sw-blockvolume-pvc-a-r1" {
					t.Errorf("%s %s: %v", r.URL.Path, r.Header.Get("Content-Type"), err)
				}
				mergePatch(doc, patch)
				*patches++
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{doc}})
		}))
		t.Cleanup(server.Close)
		return NewKubernetesDeploymentClient(KubernetesDeploymentClientConfig{BaseURL: server.URL}), doc, patches
	}
	pass := func(client *KubernetesDeploymentClient) bool {
		t.Helper()
		list, err := client.ListBlockVolumeDeployments(ctx, "default")
		if err != nil || len(list) != 1 {
			t.Fatalf("list %+v, %v", list, err)
		}
		busy, err := client.RemoveState(ctx, list[0], plan.LayoutID, "sw-block:new")
		if err != nil {
			t.Fatal(err)
		}
		return busy
	}

	client, doc, patches := deployed("/data")
	pod := doc["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	before := maps.Clone(pod)
	if !pass(client) || *patches != 1 {
		t.Fatalf("not busy, or %d patches", *patches)
	}
	remove := "[remove-dir --base /var/lib/sw-block --path /var/lib/sw-block/r1/pvc-a-12345678 --volume-id pvc-a"
	for list, args := range map[string]string{"initContainers": remove + "]", "containers": remove + " --wait]"} {
		containers := pod[list].([]any)
		first := containers[0].(map[string]any)
		if got := fmt.Sprint(first["args"]); len(containers) != 1 || got != args || first["image"] != "sw-block:new" {
			t.Errorf("%s: %v, want the one with %s", list, containers, args)
		}
		delete(pod, list)
		delete(before, list)
	}
	before["tolerations"] = []any{map[string]any{"operator": "Exists"}}
	before["volumes"] = before["volumes"].([]any)[:2] // without the Secret, which may be gone
	if !reflect.DeepEqual(pod, before) || fmt.Sprint(doc["spec"].(map[string]any)["replicas"]) != "1" {
		t.Errorf("the pod is otherwise %v, want %v, and the replicas are %v", pod, before, doc["spec"].(map[string]any)["replicas"])
	}

	doc["metadata"].(map[string]any)["generation"] = 2
	for _, c := range []struct {
		observed, replicas, updated, available int
		busy                                   bool
	}{
		{1, 1, 1, 1, true}, // the status of the replica's own pod
		{2, 1, 0, 0, true}, // that pod is still there
		{2, 0, 0, 0, true},
		{2, 1, 1, 0, true}, // the new one is at work
		{2, 1, 1, 1, false},
	} {
		doc["status"] = map[string]any{"observedGeneration": c.observed, "replicas": c.replicas, "updatedReplicas": c.updated, "availableReplicas": c.available}
		if busy := pass(client); busy != c.busy || *patches != 1 {
			t.Errorf("status %v: busy %t after %d patches, want %t after 1", doc["status"], busy, *patches, c.busy)
		}
	}

	// An emptyDir goes with the pod.
	client, _, patches = deployed("")
	if pass(client) || *patches != 0 {
		t.Errorf("a replica without a directory on its node: %d patches", *patches)
	}
}
