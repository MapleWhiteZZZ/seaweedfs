X = 'core/csi/volume_expansion.go'
M = [
 ('FailedPrecondition is passed on', X, 'code == codes.Unknown || code == codes.FailedPrecondition', 'code == codes.Unknown'),
 ('the mount of the pod is used', X, 'if staging := req.GetStagingTargetPath(); staging != "" {', 'if staging := req.GetStagingTargetPath(); false && staging != "" {'),
 ('the filesystem grows on the old size', X, 'if dev.SizeBytes < want {', 'if false && dev.SizeBytes < want {'),
 ('the disk is read once', X, 'if err != nil || dev.SizeBytes >= want {', 'if true || err != nil || dev.SizeBytes >= want {'),
 ('NVMe multipath is not asked', X, '[]string{"rescan", "rescan_controller", "nvme*/rescan_controller"}', '[]string{"rescan", "rescan_controller"}'),
 ('what is not mounted is grown', X, 'if !mounted {', 'if false && !mounted {'),
 ('sectors of 4096 bytes', X, 'sectors * 512', 'sectors * 4096'),
]
