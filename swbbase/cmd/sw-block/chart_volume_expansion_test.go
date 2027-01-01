package main

import (
	"slices"
	"testing"
)

// A claim gets larger when its request does: the chart allows it, runs the
// sidecar that asks blockcsi for it, and lets that write the claim's new size.
func TestTheChartLetsAClaimGetLarger(t *testing.T) {
	none := func(map[string]any) {}
	if class := renderChartTemplate(t, "storageclass.yaml", none)[0]; class["allowVolumeExpansion"] != true {
		t.Errorf("the StorageClass has allowVolumeExpansion %v", class["allowVolumeExpansion"])
	}
	containers := chartContainers(t, "csi-controller.yaml", none)
	resizer, provisioner := containers["csi-resizer"], containers["csi-provisioner"]
	if resizer == nil || resizer["image"] == "" || resizer["image"] == provisioner["image"] {
		t.Fatalf("the resizer is %v", resizer)
	}
	socket := stringsOf(provisioner["args"])[0]
	if args := stringsOf(resizer["args"]); !slices.Contains(args, socket) || !slices.Contains(args, "--leader-election=true") {
		t.Errorf("the resizer runs with %q; want %s and an elected leader", args, socket)
	}
	for _, doc := range renderChartTemplate(t, "rbac.yaml", none) {
		rules, _ := doc["rules"].([]any)
		for _, r := range rules {
			rule := r.(map[string]any)
			if slices.Contains(stringsOf(rule["resources"]), "persistentvolumeclaims/status") && slices.Contains(stringsOf(rule["verbs"]), "patch") {
				return
			}
		}
	}
	t.Error("no role may patch the status of a claim")
}
