package main

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

func chartMetrics(on ...string) func(map[string]any) {
	return func(v map[string]any) {
		pinnedBlockmaster(v)
		metrics := v["metrics"].(map[string]any)
		for _, name := range on {
			if part, ok := metrics[name].(map[string]any); ok {
				part["enabled"], part["labels"] = true, map[string]any{"release": "prom"}
			} else {
				metrics[name] = true
			}
		}
	}
}

func TestTheChartServesMetricsWhenAsked(t *testing.T) {
	want := []string{"--metrics-listen=:9336", "--launcher-metrics"}
	for _, on := range []bool{false, true} {
		var asked []string
		if on {
			asked = []string{"enabled"}
		}
		var pod map[string]any
		for _, doc := range renderChartTemplate(t, "blockmaster.yaml", chartMetrics(asked...)) {
			if doc["kind"] == "Deployment" {
				pod = doc["spec"].(map[string]any)["template"].(map[string]any)
			}
		}
		annotations, _ := pod["metadata"].(map[string]any)["annotations"].(map[string]any)
		if got := annotations["prometheus.io/scrape"] == "true" && annotations["prometheus.io/port"] == "9336"; got != on {
			t.Errorf("metrics %v: the pod has the annotations %v", on, annotations)
		}
		c := pod["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)
		for _, arg := range want {
			if slices.Contains(stringsOf(c["args"]), arg) != on {
				t.Errorf("metrics %v: blockmaster is started with %q", on, stringsOf(c["args"]))
			}
		}
		if got := slices.Contains(stringsOf(c["ports"]), "map[containerPort:9336 name:metrics]"); got != on {
			t.Errorf("metrics %v: blockmaster has the ports %v", on, c["ports"])
		}
	}
}

func TestTheChartInstallsMonitorsAndAlerts(t *testing.T) {
	if docs := renderChartTemplate(t, "metrics.yaml", chartMetrics("enabled")); len(docs) != 0 {
		t.Errorf("without the Prometheus operator: %v", docs)
	}
	for _, part := range []string{"podMonitor", "prometheusRule"} {
		if _, refused := renderChart(t, "metrics.yaml", chartMetrics(part), nil); !strings.Contains(refused, "metrics.enabled=true") {
			t.Errorf("%s without metrics.enabled: refused %q", part, refused)
		}
	}
	docs := map[string]map[string]any{}
	for _, doc := range renderChartTemplate(t, "metrics.yaml", chartMetrics("enabled", "podMonitor", "prometheusRule")) {
		meta := doc["metadata"].(map[string]any)
		docs[doc["kind"].(string)+" "+meta["name"].(string)] = doc
		if labels := meta["labels"].(map[string]any); labels["release"] != "prom" || labels["app.kubernetes.io/instance"] != "sw-block" {
			t.Errorf("%s has the labels %v", meta["name"], labels)
		}
	}
	for name, selector := range map[string]string{
		"PodMonitor sw-block-seaweed-block-master":  "map[matchLabels:map[app:sw-blockmaster]]",
		"PodMonitor sw-block-seaweed-block-volumes": "map[matchExpressions:[map[key:sw-block.seaweedfs.com/volume operator:Exists]]]",
	} {
		spec, _ := docs[name]["spec"].(map[string]any)
		if got := stringsOf([]any{spec["selector"], spec["podMetricsEndpoints"]}); got[0] != selector || got[1] != "[map[interval:30s port:metrics]]" {
			t.Errorf("%s: %q", name, got)
		}
	}
	rule, _ := docs["PrometheusRule sw-block-seaweed-block"]["spec"].(map[string]any)
	groups, _ := rule["groups"].([]any)
	if len(docs) != 3 || len(groups) != 1 || len(groups[0].(map[string]any)["rules"].([]any)) < 10 {
		t.Errorf("%d documents, the rule %v", len(docs), rule)
	}
}

// An alert on a metric that nobody writes never fires.
func TestAlertsNameMetricsThatExist(t *testing.T) {
	read := func(path ...string) string {
		b, err := os.ReadFile(filepath.Join(append([]string{"..", ".."}, path...)...))
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	code := read("core", "host", "volume", "metrics.go") + read("core", "host", "volume", "wal_hold_metrics.go") + read("core", "host", "master", "metrics.go")
	named := regexp.MustCompile(`swblock_[a-z_]+`).FindAllString(read("charts", "seaweed-block", "files", "alerts.yaml"), -1)
	if len(named) < 10 {
		t.Fatalf("the alerts name %q", named)
	}
	for _, name := range named {
		if base := regexp.MustCompile(`(_seconds)_(bucket|count|sum)$`).ReplaceAllString(name, "$1"); !strings.Contains(code, `"`+base+`"`) {
			t.Errorf("an alert goes by %s, which no program writes", name)
		}
	}
}
