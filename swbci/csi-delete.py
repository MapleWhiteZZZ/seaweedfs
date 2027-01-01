M=[
('a volume that has served is not deleted', 'core/host/master/services.go', 'recorded && s.host.launcherKeepsVolumes() {', 'false && recorded && s.host.launcherKeepsVolumes() {'),
('a replica that reports does not count', 'core/host/master/launched_volume_delete.go', 'if slices.ContainsFunc(deployed, isIt) || silent < h.cfg.Freshness.EffectiveFreshnessWindow() {', 'if slices.ContainsFunc(deployed, isIt) || silent < 0 {'),
('a master that was paused is sure', 'core/host/master/launched_volume_delete.go', 'if now.Sub(h.deletesAt) >= window {', 'if h.deletesAt.IsZero() {'),
('a deletion that is not committed ends the Deployments', 'core/host/master/launcher_plan.go', 'if h.launcherKeepsVolumes() && !slices.Contains(result.DeletedVolumes, placement.VolumeID) {', 'if false && !slices.Contains(result.DeletedVolumes, placement.VolumeID) {'),
('the ports of a deleted volume are free at once', 'core/host/master/launcher_plan.go', '\t\t\tports.reserve(placement, nodes) // its replicas may still run\n', ''),
('a deleted volume on a server that is gone keeps its Deployments', 'core/host/master/launcher_plan.go', '\t\tif stores.Deletions.Reserved(placement.VolumeID) {', '\t\tif _, err := lifecycle.PlanBlockVolumeWorkloads(volume, placement, nodes, cfg); err == nil && stores.Deletions.Reserved(placement.VolumeID) {'),
]
