package launcher

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

// serviceAPI answers as the Kubernetes API server does, as far as a volume's
// Service needs it, and keeps what it was sent: "<method> <path>" -> body.
type serviceAPI struct {
	t         *testing.T
	clusterIP string
	items     []any
	got       map[string]map[string]any
	order     []string
}

func (a *serviceAPI) client() *KubernetesDeploymentClient {
	a.got = map[string]map[string]any{}
	server := httptest.NewServer(a)
	a.t.Cleanup(server.Close)
	return NewKubernetesDeploymentClient(KubernetesDeploymentClientConfig{BaseURL: server.URL, Token: "tok"})
}

func (a *serviceAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	call := r.Method + " " + r.URL.Path
	raw, _ := io.ReadAll(r.Body)
	body := map[string]any{}
	if r.Method == http.MethodPatch {
		if err := json.Unmarshal(raw, &body); err != nil {
			a.t.Errorf("%s: body %q: %v", call, raw, err)
		}
		if ct, q := r.Header.Get("Content-Type"), r.URL.Query(); ct != "application/apply-patch+yaml" || q.Get("fieldManager") != defaultFieldManager || q.Get("force") != "true" {
			a.t.Errorf("%s: content type %q, query %v; want a forced server-side apply of the launcher", call, ct, q)
		}
	}
	a.got[call] = body
	a.order = append(a.order, call)
	switch {
	case r.Method == http.MethodGet:
		if s := r.URL.Query().Get("labelSelector"); s != LabelApp+"="+AppBlockVolume {
			a.t.Errorf("%s: labelSelector %q", call, s)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"items": a.items})
	case strings.Contains(r.URL.Path, "/services/"):
		_ = json.NewEncoder(w).Encode(map[string]any{"metadata": map[string]any{"uid": "uid-1"}, "spec": map[string]any{"clusterIP": a.clusterIP}})
	}
}

func jsonOf(t *testing.T, s string) map[string]any {
	t.Helper()
	out := map[string]any{}
	if err := json.Unmarshal([]byte(s), &out); err != nil {
		t.Fatal(err)
	}
	return out
}

// The Service of a volume leads to the one endpoint it is given, and its own
// address is the answer. It has no selector: Kubernetes must not choose.
func TestAVolumeServiceLeadsToTheEndpointItIsGiven(t *testing.T) {
	for _, tc := range []struct {
		name, protocol, addr, clusterIP string
		want, family, host              string
		servicePort, port               int
	}{
		{"nvme", "nvme", "192.0.2.7:4431", "198.51.100.9", "198.51.100.9:4420", "IPv4", "192.0.2.7", 4420, 4431},
		{"iscsi", "iscsi", "192.0.2.7:3271", "198.51.100.9", "198.51.100.9:3260", "IPv4", "192.0.2.7", 3260, 3271},
		{"IPv6", "nvme", "[2001:db8::7]:4431", "2001:db8:1::9", "[2001:db8:1::9]:4420", "IPv6", "2001:db8::7", 4420, 4431},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := &serviceAPI{t: t, clusterIP: tc.clusterIP}
			addr, err := api.client().ApplyVolumeService(context.Background(), "ns", VolumeEndpoint{VolumeID: "pvc-a", Protocol: tc.protocol, Addr: tc.addr})
			if err != nil || addr != tc.want {
				t.Fatalf("address %q, %v; want %q", addr, err, tc.want)
			}
			const service, slice = "PATCH /api/v1/namespaces/ns/services/sw-blockvolume-pvc-a", "PATCH /apis/discovery.k8s.io/v1/namespaces/ns/endpointslices/sw-blockvolume-pvc-a"
			if want := []string{service, slice}; !reflect.DeepEqual(api.order, want) {
				t.Fatalf("calls %q, want %q", api.order, want)
			}
			for call, want := range map[string]map[string]any{
				service: jsonOf(t, `{"apiVersion": "v1", "kind": "Service",
					"metadata": {"name": "sw-blockvolume-pvc-a", "namespace": "ns", "labels": {"app": "sw-blockvolume", "sw-block.seaweedfs.com/volume": "pvc-a"}},
					"spec": {"type": "ClusterIP", "ipFamilyPolicy": "SingleStack", "ipFamilies": ["`+tc.family+`"],
						"ports": [{"name": "`+tc.protocol+`", "protocol": "TCP", "port": `+jsonInt(tc.servicePort)+`}]}}`),
				slice: jsonOf(t, `{"apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
					"metadata": {"name": "sw-blockvolume-pvc-a", "namespace": "ns",
						"labels": {"app": "sw-blockvolume", "sw-block.seaweedfs.com/volume": "pvc-a", "kubernetes.io/service-name": "sw-blockvolume-pvc-a", "endpointslice.kubernetes.io/managed-by": "sw-block-launcher"},
						"ownerReferences": [{"apiVersion": "v1", "kind": "Service", "name": "sw-blockvolume-pvc-a", "uid": "uid-1"}]},
					"addressType": "`+tc.family+`", "endpoints": [{"addresses": ["`+tc.host+`"], "conditions": {"ready": true}}],
					"ports": [{"name": "`+tc.protocol+`", "protocol": "TCP", "port": `+jsonInt(tc.port)+`}]}`),
			} {
				if !reflect.DeepEqual(api.got[call], want) {
					t.Errorf("%s\n got %v\nwant %v", call, api.got[call], want)
				}
			}
		})
	}
}

func jsonInt(n int) string {
	raw, _ := json.Marshal(n)
	return string(raw)
}

// What cannot have a Service is refused before Kubernetes is asked.
func TestAVolumeServiceThatCannotBeIsRefused(t *testing.T) {
	good := VolumeEndpoint{VolumeID: "pvc-a", Protocol: "nvme", Addr: "192.0.2.7:4420"}
	for name, change := range map[string]func(*VolumeEndpoint){
		"an id with an underscore": func(e *VolumeEndpoint) { e.VolumeID = "pvc_a" }, // "pvc-a" as a name, which is another volume's
		"an id with an upper case": func(e *VolumeEndpoint) { e.VolumeID = "PVC-a" },
		"no id":                    func(e *VolumeEndpoint) { e.VolumeID = "" },
		"a long id":                func(e *VolumeEndpoint) { e.VolumeID = strings.Repeat("a", 49) },
		"another protocol":         func(e *VolumeEndpoint) { e.Protocol = "nbd" },
		"a host name":              func(e *VolumeEndpoint) { e.Addr = "node-a:4420" },
	} {
		t.Run(name, func(t *testing.T) {
			api := &serviceAPI{t: t, clusterIP: "198.51.100.9"}
			ep := good
			change(&ep)
			if addr, err := api.client().ApplyVolumeService(context.Background(), "ns", ep); err == nil || len(api.order) != 0 {
				t.Fatalf("address %q, %v, calls %q; want an error and no call", addr, err, api.order)
			}
		})
	}
	api := &serviceAPI{t: t, clusterIP: "None"}
	if addr, err := api.client().ApplyVolumeService(context.Background(), "ns", good); err == nil {
		t.Fatalf("a Service without an address: %q, want an error", addr)
	}
}

func TestTheVolumeServicesOfTheLauncherAreListedAndDeleted(t *testing.T) {
	item := func(name, volume string) any {
		return map[string]any{"metadata": map[string]any{"name": name, "labels": map[string]string{LabelApp: AppBlockVolume, LabelVolume: volume}}}
	}
	api := &serviceAPI{t: t, items: []any{item("sw-blockvolume-pvc-a", "pvc-a"), item("somebody-elses", "pvc-b"), item("sw-blockvolume-", "")}}
	c := api.client()
	if got, err := c.ListVolumeServices(context.Background(), "ns"); err != nil || !reflect.DeepEqual(got, []string{"pvc-a"}) {
		t.Fatalf("listed %q, %v; want pvc-a, the only one with the launcher's name", got, err)
	}
	if err := c.DeleteVolumeService(context.Background(), "ns", "pvc-a"); err != nil {
		t.Fatal(err)
	}
	if want := "DELETE /api/v1/namespaces/ns/services/sw-blockvolume-pvc-a"; api.order[len(api.order)-1] != want {
		t.Fatalf("calls %q, want %q last", api.order, want)
	}
}

func TestReplicasWriteThroughWhereAHostCanFollow(t *testing.T) {
	for _, tc := range []struct {
		name                string
		on                  bool
		replicas            int
		protocol, transport string
		want                bool
	}{
		{"off", false, 2, "iscsi", "", false},
		{"iSCSI", true, 2, "iscsi", "", true},
		{"NVMe/TCP", true, 2, "nvme", "tcp", true},
		{"NVMe/RDMA", true, 2, "nvme", "rdma", false},
		{"one replica", true, 1, "iscsi", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := sampleWorkloadPlan()
			plan.Protocol, plan.NVMeTransport, plan.Replicas = tc.protocol, tc.transport, plan.Replicas[:tc.replicas]
			manifests, err := RenderBlockVolumeDeployments(plan, K8sRenderConfig{MasterAddr: "m:9333", ReplicationAck: "sync-quorum", ExternalNVMe: true, WriteThrough: tc.on})
			if err != nil {
				t.Fatal(err)
			}
			for _, m := range manifests {
				if got := strings.Contains(string(m.YAML), "--write-through"); got != tc.want {
					t.Errorf("%s: --write-through %v, want %v", m.Name, got, tc.want)
				}
			}
		})
	}
}
