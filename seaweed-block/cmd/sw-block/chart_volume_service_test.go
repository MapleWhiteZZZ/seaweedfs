package main

import (
	"slices"
	"strings"
	"testing"
)

// replication.volumeService gives blockmaster the flag and the permissions it
// needs for it, and nothing without the value. Values it cannot work with are
// refused.
func TestChartRendersTheVolumeServiceOrRefuses(t *testing.T) {
	for _, c := range []struct {
		name        string
		on          bool
		ack         string
		nvme, iscsi bool
		refused     string
	}{
		{"off", false, "sync-quorum", true, false, ""},
		{"NVMe", true, "sync-quorum", true, false, ""},
		{"iSCSI", true, "sync-all", false, true, ""},
		{"best-effort", true, "best-effort", true, false, "requires replication.ackProfile sync-quorum or sync-all"},
		{"no frontend on the network", true, "sync-quorum", false, false, "requires network.externalNVMe or network.externalISCSI"},
	} {
		t.Run(c.name, func(t *testing.T) {
			edit := func(v map[string]any) {
				replication, network := v["replication"].(map[string]any), v["network"].(map[string]any)
				replication["volumeService"], replication["ackProfile"] = c.on, c.ack
				network["externalNVMe"], network["externalISCSI"] = c.nvme, c.iscsi
				v["compat"].(map[string]any)["launcherReplicationAckFlag"] = true
				v["chap"].(map[string]any)["enabled"] = c.iscsi
				v["blockmaster"].(map[string]any)["nodeSelector"] = map[string]any{"kubernetes.io/hostname": "n1"}
			}
			text, refused := renderChartText(t, "blockmaster.yaml", edit, nil)
			if c.refused != "" {
				if !strings.Contains(refused, c.refused) {
					t.Fatalf("refused %q, want %q", refused, c.refused)
				}
				return
			}
			if got := strings.Contains(text, "--launcher-volume-service"); refused != "" || got != c.on {
				t.Fatalf("the flag is rendered: %t, want %t (refused %q)", got, c.on, refused)
			}
			verbs := map[string][]any{}
			for _, object := range renderChartTemplate(t, "rbac.yaml", edit) {
				if object["kind"] != "Role" {
					continue
				}
				for _, r := range object["rules"].([]any) {
					rule := r.(map[string]any)
					for _, resource := range rule["resources"].([]any) {
						verbs[resource.(string)] = rule["verbs"].([]any)
					}
				}
			}
			for resource, need := range map[string][]any{
				"services":       {"list", "create", "patch", "delete"},
				"endpointslices": {"create", "patch"},
			} {
				for _, verb := range need {
					if got := slices.Contains(verbs[resource], verb); got != c.on {
						t.Errorf("blockmaster may %s %s: %t, want %t", verb, resource, got, c.on)
					}
				}
			}
		})
	}
}
