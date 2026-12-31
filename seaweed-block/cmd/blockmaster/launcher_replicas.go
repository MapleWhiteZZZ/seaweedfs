package main

import (
	"context"
	"slices"

	"github.com/seaweedfs/seaweed-block/core/host/master"
	"github.com/seaweedfs/seaweed-block/core/launcher"
)

var newDeploymentClient = launcher.NewInClusterDeploymentClient // a test has a server of its own

// replicaDeployments lists the replicas' Deployments that a launcher pass may
// end: not those of a volume that this blockmaster knows nothing of.
func replicaDeployments(h *master.Host, client *launcher.KubernetesDeploymentClient, namespace string) ([]launcher.DeploymentIdentity, error) {
	existing, err := client.ListBlockVolumeDeployments(context.Background(), namespace)
	return slices.DeleteFunc(existing, func(d launcher.DeploymentIdentity) bool {
		volumeID := d.Labels[launcher.LabelVolume]
		return volumeID != "" && h.LeaveUnknownVolume(volumeID)
	}), err
}
