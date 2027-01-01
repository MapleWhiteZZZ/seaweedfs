package main

import (
	"bytes"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/seaweedfs/seaweed-block/core/ops"
)

func peerValues(peers ...any) func(map[string]any) {
	return func(v map[string]any) {
		v["blockmaster"].(map[string]any)["peers"] = peers
		v["blockNodes"] = []any{
			map[string]any{"name": "a", "internalIP": "192.0.2.1"},
			map[string]any{"name": "b", "internalIP": "192.0.2.2", "kubernetesNode": "node-b"},
			map[string]any{"name": "c", "internalIP": "192.0.2.3"},
			map[string]any{"name": "d", "internalIP": "192.0.2.4"},
		}
	}
}

// With blockmaster.peers the chart runs blockmaster on each of those nodes and
// on no other one, tells each of them about all, and replaces one at a time.
func TestChartRunsBlockmasterOnEachPeer(t *testing.T) {
	docs := renderChartTemplate(t, "blockmaster.yaml", peerValues("b", "a", "d"))
	raw, err := yaml.Marshal(docs[0]["spec"])
	if err != nil {
		t.Fatal(err)
	}
	var spec struct {
		Replicas        int
		MinReadySeconds int `yaml:"minReadySeconds"`
		Strategy        struct {
			Type          string
			RollingUpdate struct {
				MaxSurge       int `yaml:"maxSurge"`
				MaxUnavailable int `yaml:"maxUnavailable"`
			} `yaml:"rollingUpdate"`
		}
		Template struct {
			Spec struct {
				NodeSelector map[string]string `yaml:"nodeSelector"`
				HostNetwork  bool              `yaml:"hostNetwork"`
				Affinity     any
				Containers   []struct {
					Args  []string
					Ports []struct {
						ContainerPort int `yaml:"containerPort"`
					}
				}
			}
		}
	}
	if err := yaml.Unmarshal(raw, &spec); err != nil {
		t.Fatal(err)
	}
	pod := spec.Template.Spec
	s := spec.Strategy
	if spec.Replicas != 3 || spec.MinReadySeconds < 10 || s.Type != "RollingUpdate" || s.RollingUpdate.MaxSurge != 0 || s.RollingUpdate.MaxUnavailable != 1 {
		t.Errorf("not one on each of the three, replaced one at a time: %+v", spec)
	}
	var want any
	if err := yaml.Unmarshal([]byte(`nodeAffinity: {requiredDuringSchedulingIgnoredDuringExecution: {nodeSelectorTerms: [
  {matchExpressions: [{key: kubernetes.io/hostname, operator: In, values: [node-b, a, d]}]}]}}`), &want); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(pod.Affinity, want) || pod.NodeSelector != nil || !pod.HostNetwork {
		t.Errorf("the nodes: affinity=%v nodeSelector=%v hostNetwork=%v", pod.Affinity, pod.NodeSelector, pod.HostNetwork)
	}
	c := pod.Containers[0]
	for _, arg := range []string{"--peers=192.0.2.2:9335,192.0.2.1:9335,192.0.2.4:9335", "--peer-dir=/var/lib/sw-block/peer"} {
		if !slices.Contains(c.Args, arg) {
			t.Errorf("no %s in %v", arg, c.Args)
		}
	}
	// A port that is declared keeps a second one off the node.
	if len(c.Ports) != 2 || c.Ports[0].ContainerPort != 9333 || c.Ports[1].ContainerPort != 9335 {
		t.Errorf("ports %v", c.Ports)
	}
}

func TestChartRefusesPeersThatWouldLoseTheState(t *testing.T) {
	blockmaster := func(v map[string]any) map[string]any { return v["blockmaster"].(map[string]any) }
	on := func(pod map[string]any) map[string]any {
		pod["volumes"] = []any{map[string]any{"name": "state", "hostPath": map[string]any{"path": "/x"}}}
		return map[string]any{"spec": map[string]any{"template": map[string]any{"spec": pod}}}
	}
	pinnedTo := func(node string) map[string]any {
		return on(map[string]any{"nodeSelector": map[string]any{"kubernetes.io/hostname": node}})
	}
	selector := func(node string, edit func(map[string]any)) func(map[string]any) {
		return func(v map[string]any) {
			edit(v)
			blockmaster(v)["nodeSelector"] = map[string]any{"kubernetes.io/hostname": node}
		}
	}
	const first = "must start with the node that has blockmaster's stores, "
	for _, c := range []struct {
		name    string
		edit    func(map[string]any)
		running map[string]any
		want    string
	}{
		{"two", peerValues("a", "b"), nil, "needs three nodes"},
		{"an unknown node", peerValues("a", "b", "x"), nil, `"x" is not the name of one of blockNodes`},
		{"ephemeral state", func(v map[string]any) { peerValues("a", "b", "c")(v); blockmaster(v)["stateHostPath"] = "" }, nil, "needs blockmaster.stateHostPath"},
		{"three, new", peerValues("a", "b", "c"), nil, ""},
		{"three, new, the selector names the first", selector("node-b", peerValues("b", "a", "c")), nil, ""},
		{"the selector names another one", selector("a", peerValues("b", "a", "c")), nil, first + "a"},
		{"over one on the first node", peerValues("b", "a", "c"), pinnedTo("node-b"), ""},
		{"over one on another peer", peerValues("b", "a", "c"), pinnedTo("a"), first + "a"},
		{"over one on a node that is no peer", peerValues("a", "b", "c"), pinnedTo("d"), first + "d"},
		{"over peers, another first one", selector("a", peerValues("d", "b", "c")), on(map[string]any{"affinity": map[string]any{"nodeAffinity": "x"}}), ""},
	} {
		_, got := renderChart(t, "blockmaster.yaml", c.edit, c.running)
		if c.want == "" && got != "" || c.want != "" && !strings.Contains(got, c.want) {
			t.Errorf("%s: render refused %q, want %q", c.name, got, c.want)
		}
	}
}

func TestOpsGenerateHelmValuesBlockmasters(t *testing.T) {
	old := opsGenerateHelmValuesRunCommand
	opsGenerateHelmValuesRunCommand = fixtureCmdKubectl(map[string]string{"kubectl get nodes -o wide --no-headers": cmdHelmNodeWide})
	defer func() { opsGenerateHelmValuesRunCommand = old }()
	generate := func(args ...string) (map[string]any, string) {
		out := filepath.Join(t.TempDir(), "values.yaml")
		var stdout, stderr bytes.Buffer
		if code := run(append([]string{"ops", "generate-helm-values", "--out", out}, args...), &stdout, &stderr); code != ops.VolumeStatusExitOK {
			return nil, stderr.String()
		}
		raw, err := os.ReadFile(out)
		if err != nil {
			t.Fatal(err)
		}
		values := map[string]any{}
		if err := yaml.Unmarshal(raw, &values); err != nil {
			t.Fatal(err)
		}
		return values, ""
	}
	values, _ := generate("--blockmasters", "3")
	nodes := values["blockNodes"].([]any)
	var want []any
	for _, n := range nodes[:3] {
		want = append(want, n.(map[string]any)["name"])
	}
	if got := values["blockmaster"].(map[string]any)["peers"]; !reflect.DeepEqual(got, want) {
		t.Errorf("peers %v, want the first three nodes %v", got, want)
	}
	// What it writes renders.
	if _, refused := renderChart(t, "blockmaster.yaml", func(v map[string]any) {
		for k, x := range values["blockmaster"].(map[string]any) {
			v["blockmaster"].(map[string]any)[k] = x
		}
		v["blockNodes"] = nodes
	}, nil); refused != "" {
		t.Errorf("the chart refuses the values: %s", refused)
	}
	values, _ = generate()
	if _, ok := values["blockmaster"].(map[string]any)["peers"]; ok {
		t.Error("peers without --blockmasters")
	}
	for _, args := range [][]string{
		{"--blockmasters", "2"}, {"--blockmasters", "0"}, {"--blockmasters", "5"},
		{"--blockmasters", "3", "--node-limit", "2"}, {"--blockmasters", "3", "--restart-persistence", "ephemeral"},
	} {
		if _, refused := generate(args...); !strings.Contains(refused, "--blockmasters=") {
			t.Errorf("%v: refused %q", args, refused)
		}
	}
}
