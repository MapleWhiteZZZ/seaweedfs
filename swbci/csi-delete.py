M=[
('a volume that has served is not deleted', 'core/host/master/services.go', 'recorded && s.host.launcherKeepsVolumes() {', 'false && recorded && s.host.launcherKeepsVolumes() {'),
('a replica that reports does not count', 'core/host/master/launched_volume_delete.go', 'EffectiveFreshnessWindow(); silent < window {', 'EffectiveFreshnessWindow(); silent < 0*window {'),
('silence once is enough', 'core/host/master/launched_volume_delete.go', 'quiet[volume] < window/2 {', 'quiet[volume] < 0 {'),
('a pause counts in full', 'core/host/master/launched_volume_delete.go', 'step := min(now.Sub(h.deletesAt), time.Second)', 'step := now.Sub(h.deletesAt)'),
('a launcher pass ends the delete of a volume with a holder', 'core/host/master/launched_volume_delete.go', '\tif !h.launcherKeepsVolumes() {\n\t\treturn nil', '\tif false {\n\t\treturn nil'),
('the plan names a volume with a holder as deleted', 'core/host/master/launcher_plan.go', 'if h.launcherKeepsVolumes() && stores.Deletions.CommittedSnapshot(', 'if stores.Deletions.CommittedSnapshot('),
('the record goes before the bindings', 'core/host/master/launched_volume_delete.go', '\tif err := stores.WorkspaceBindings.DeleteVolume(volume); err != nil {', '\tif err := errors.Join(stores.Volumes.DeleteVolume(volume), stores.WorkspaceBindings.DeleteVolume(volume)); err != nil {'),
('a deletion that is not committed ends the Deployments', 'core/host/master/launcher_plan.go', 'if h.launcherKeepsVolumes() && !slices.Contains(result.DeletedVolumes, placement.VolumeID) {', 'if false && !slices.Contains(result.DeletedVolumes, placement.VolumeID) {'),
('the ports of a deleted volume are free at once', 'core/host/master/launcher_plan.go', '\t\t\tports.reserve(placement, nodes) // its replicas may still run\n', ''),
('a deleted volume on a server that is gone keeps its Deployments', 'core/host/master/launcher_plan.go', '\t\tif stores.Deletions.Reserved(placement.VolumeID) {', '\t\tif _, err := lifecycle.PlanBlockVolumeWorkloads(volume, placement, nodes, cfg); err == nil && stores.Deletions.Reserved(placement.VolumeID) {'),
]
