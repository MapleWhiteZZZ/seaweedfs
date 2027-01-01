N='core/csi/node.go'
M=[
('the code stays Internal',N,'	if status.Code(err) == codes.Internal {\n		// The session or path','	if false {\n		// The session or path'),
('a refusal is Aborted too',N,'	if status.Code(err) == codes.Internal {\n		// The session or path','	if err != nil {\n		// The session or path'),
('the reason is lost',N,'err = status.Error(codes.Aborted, status.Convert(err).Message())','err = status.Error(codes.Aborted, "")'),
('a path that does not come up refuses',N,'return status.Errorf(codes.Internal, "NVMe %q missing','return status.Errorf(codes.FailedPrecondition, "NVMe %q missing'),
('a record that cannot be written refuses','core/csi/node_state.go','return false, status.Errorf(codes.Internal, "volume %s: record the stage','return false, status.Errorf(codes.FailedPrecondition, "volume %s: record the stage'),
('several devices after the connect refuse',N,'status.Errorf(codes.Aborted, "volume %s: %v; nothing was formatted','status.Errorf(codes.FailedPrecondition, "volume %s: %v; nothing was formatted'),
('a stale path after the connect refuses',N,'// The paths are connected: not a code that kubelet takes as final.\n			return nil, status.Error(codes.Aborted, status.Convert(err).Message())','return nil, err'),
('a second portal after the login refuses',N,'code = codes.Aborted // this stage','code = codes.FailedPrecondition // this stage'),
]
