P='core/frontend/iscsi/portal.go'
M=[
('a dead address is given out',P,'	if addr == "" || !takesConnections(addr) {\n','	if addr == "" {\n'),
('an unknown name is told to come again',P,'	if !known {\n','	if !known && addr != "" {\n'),
('an accept error ends the portal',P,'			<-time.After(portalAcceptPause)\n			continue\n','			return\n'),
('a login of 8 MiB is waited for',P,'req.Opcode() != OpLoginReq || n > rfcMaxRecvDataSegmentLength','req.Opcode() != OpLoginReq'),
('a connection that sends nothing keeps its place',P,'			_ = (<-latest).Close()\n','			return\n'),
]
