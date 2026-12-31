package launcher

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/netip"
	"net/url"
)

// VolumeEndpoint is what the address of a volume leads to: the frontend of
// its primary.
type VolumeEndpoint struct {
	VolumeID string
	Protocol string // "nvme" or "iscsi"
	Addr     string // IP address and port
}

// ApplyVolumeService makes the Service of a volume lead to ep and returns the
// address of the Service, which stays the same. The Service has no selector,
// because only blockmaster knows which replica is the primary; its one
// endpoint is in an EndpointSlice. Kubernetes deletes that with the Service.
func (c *KubernetesDeploymentClient) ApplyVolumeService(ctx context.Context, namespace string, ep VolumeEndpoint) (string, error) {
	name, err := volumeServiceName(ep.VolumeID)
	if err != nil {
		return "", err
	}
	port, ok := map[string]uint16{"nvme": 4420, "iscsi": 3260}[ep.Protocol]
	if !ok {
		return "", fmt.Errorf("launcher: volume %s: no Service for protocol %q", ep.VolumeID, ep.Protocol)
	}
	to, err := netip.ParseAddrPort(ep.Addr)
	if err != nil {
		return "", fmt.Errorf("launcher: volume %s: the frontend address of its primary: %w", ep.VolumeID, err)
	}
	family := "IPv4"
	if to.Addr().Is6() {
		family = "IPv6"
	}
	labels := map[string]string{LabelApp: AppBlockVolume, LabelVolume: ep.VolumeID}
	var service struct {
		Metadata struct {
			UID string `json:"uid"`
		} `json:"metadata"`
		Spec struct {
			ClusterIP string `json:"clusterIP"`
		} `json:"spec"`
	}
	if err := c.apply(ctx, "/api/v1", namespace, "services", name, map[string]any{
		"apiVersion": "v1",
		"kind":       "Service",
		"metadata":   map[string]any{"name": name, "namespace": namespace, "labels": labels},
		"spec": map[string]any{
			"type":           "ClusterIP",
			"ipFamilyPolicy": "SingleStack",
			"ipFamilies":     []string{family},
			"ports":          []any{map[string]any{"name": ep.Protocol, "protocol": "TCP", "port": port}},
		},
	}, &service); err != nil {
		return "", err
	}
	at, err := netip.ParseAddr(service.Spec.ClusterIP)
	if err != nil {
		return "", fmt.Errorf("launcher: Service %s/%s has no address: %w", namespace, name, err)
	}
	labels = maps.Clone(labels)
	labels["kubernetes.io/service-name"] = name
	labels["endpointslice.kubernetes.io/managed-by"] = c.fieldManager
	if err := c.apply(ctx, "/apis/discovery.k8s.io/v1", namespace, "endpointslices", name, map[string]any{
		"apiVersion": "discovery.k8s.io/v1",
		"kind":       "EndpointSlice",
		"metadata": map[string]any{"name": name, "namespace": namespace, "labels": labels,
			"ownerReferences": []any{map[string]any{"apiVersion": "v1", "kind": "Service", "name": name, "uid": service.Metadata.UID}}},
		"addressType": family,
		"endpoints":   []any{map[string]any{"addresses": []string{to.Addr().String()}, "conditions": map[string]any{"ready": true}}},
		"ports":       []any{map[string]any{"name": ep.Protocol, "protocol": "TCP", "port": to.Port()}},
	}, nil); err != nil {
		return "", err
	}
	return netip.AddrPortFrom(at, port).String(), nil
}

// ListVolumeServices returns the volumes that have a Service of the launcher.
func (c *KubernetesDeploymentClient) ListVolumeServices(ctx context.Context, namespace string) ([]string, error) {
	u := c.objectURL("/api/v1", namespace, "services", "")
	u.RawQuery = url.Values{"labelSelector": {LabelApp + "=" + AppBlockVolume}}.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	var list struct {
		Items []struct {
			Metadata struct {
				Name   string            `json:"name"`
				Labels map[string]string `json:"labels"`
			} `json:"metadata"`
		} `json:"items"`
	}
	if err := c.doJSON(req, http.StatusOK, &list); err != nil {
		return nil, err
	}
	var volumes []string
	for _, s := range list.Items {
		volume := s.Metadata.Labels[LabelVolume]
		if name, err := volumeServiceName(volume); err == nil && name == s.Metadata.Name {
			volumes = append(volumes, volume)
		}
	}
	return volumes, nil
}

// DeleteVolumeService deletes the Service of a volume; its address is gone.
func (c *KubernetesDeploymentClient) DeleteVolumeService(ctx context.Context, namespace, volumeID string) error {
	name, err := volumeServiceName(volumeID)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, c.objectURL("/api/v1", namespace, "services", name).String(), nil)
	if err != nil {
		return err
	}
	return c.do(req, http.StatusOK, http.StatusAccepted, http.StatusNotFound)
}

// volumeServiceName refuses an id that a Service cannot be named after as it
// is: two volumes must not come to the same name. The ids that the CSI driver
// makes can.
func volumeServiceName(volumeID string) (string, error) {
	name := "sw-blockvolume-" + volumeID
	if volumeID == "" || dnsLabel(volumeID) != volumeID || len(name) > 63 {
		return "", fmt.Errorf("launcher: volume %q can have no Service: its id must be at most 48 lowercase letters, digits and '-'", volumeID)
	}
	return name, nil
}

// apply creates or changes one object (server-side apply) and decodes the
// answer into out unless that is nil.
func (c *KubernetesDeploymentClient) apply(ctx context.Context, group, namespace, kind, name string, object, out any) error {
	body, err := json.Marshal(object)
	if err != nil {
		return err
	}
	u := c.objectURL(group, namespace, kind, name)
	u.RawQuery = url.Values{"fieldManager": {c.fieldManager}, "force": {"true"}}.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, u.String(), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/apply-patch+yaml") // JSON is YAML
	resp, err := c.send(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return responseError(resp)
	}
	if out == nil {
		return nil
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("launcher: decode Kubernetes response: %w", err)
	}
	return nil
}

func (c *KubernetesDeploymentClient) objectURL(group, namespace, kind, name string) *url.URL {
	u := *c.base
	u.Path = group + "/namespaces/" + url.PathEscape(namespace) + "/" + kind
	if name != "" {
		u.Path += "/" + url.PathEscape(name)
	}
	return &u
}
