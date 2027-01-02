package launcher

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"path"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
)

// annotationRemoves is on a Deployment that removes the directory of a replica:
// that directory, as its containers see it.
const annotationRemoves = "sw-block.seaweedfs.com/removes"

// RemoveState removes what the replica of a deleted volume has on its node,
// before its Deployment d is deleted. Only a pod reaches that directory, so d
// becomes the Deployment of a pod that does it: its first container is
// "sw-block remove-dir", its second waits. Kubernetes starts that pod when the
// replica's pod is gone (the strategy is Recreate), and remove-dir is refused
// while a blockvolume of the volume has its lock on the node.
//
// busy: d is not to be deleted yet. Every pass calls it, until it is not busy.
func (c *KubernetesDeploymentClient) RemoveState(ctx context.Context, d DeploymentIdentity, layoutID, image string) (busy bool, err error) {
	if d.StateHostPath == nil || d.Removed {
		return false, nil
	}
	if d.Removes {
		return true, nil
	}
	volume := d.Labels[LabelVolume]
	dir, err := stateDir(stateMountPath, volume, layoutID, d.Labels[LabelReplica])
	if err != nil {
		return true, fmt.Errorf("launcher: %s: %w", d.Name, err)
	}
	containers := func(name string, more ...string) []map[string]any {
		return []map[string]any{{
			"name":            name,
			"image":           image,
			"command":         []string{"/usr/local/bin/sw-block"},
			"args":            append([]string{"remove-dir", "--base", stateMountPath, "--path", dir, "--volume-id", volume}, more...),
			"securityContext": map[string]any{"runAsUser": 0},
			"volumeMounts":    []map[string]any{{"name": "state", "mountPath": stateMountPath}, {"name": "locks", "mountPath": durable.HostVolumeLockDir}},
		}}
	}
	// What the patch does not name stays, such as the node. The replica's other
	// volumes do not: the pod would not start without a Secret that is gone.
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{"annotations": map[string]any{annotationRemoves: dir}},
		"spec": map[string]any{"replicas": 1, "template": map[string]any{"spec": map[string]any{
			"initContainers": containers("remove-dir"),
			"containers":     containers("removed", "--wait"),
			"volumes": []map[string]any{
				{"name": "state", "hostPath": d.StateHostPath},
				{"name": "locks", "hostPath": map[string]any{"path": durable.HostVolumeLockDir, "type": "DirectoryOrCreate"}},
			},
			"tolerations": []map[string]any{{"operator": "Exists"}},
		}}},
	})
	if err != nil {
		return true, err
	}
	endpoint := c.apiPath(d.Namespace, "deployments/"+url.PathEscape(d.Name))
	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, endpoint.String(), bytes.NewReader(patch))
	if err != nil {
		return true, err
	}
	req.Header.Set("Content-Type", "application/merge-patch+json") // a list in it takes the place of the old one
	return true, c.do(req, http.StatusOK)
}

// stateDir is the directory that a replica has of its volume, below base.
func stateDir(base, volume, layoutID, replica string) (string, error) {
	if layoutID == "" {
		return path.Join(base, volume, replica), nil
	}
	id, err := layout.ParseVolumeID(layoutID)
	return path.Join(base, replica, layout.VolumeDir(volume, id)), err
}
