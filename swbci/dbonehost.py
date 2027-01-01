P='core/frontend/iscsi/initiator_port.go'; L='core/frontend/iscsi/login.go'; T='core/frontend/iscsi/target.go'
IF='			if other.name != port.name {\n'
M=[
('another host is let in',P,IF,'			if false && other.name != port.name {\n'),
('also without the option',P,'	if p.oneHost {\n','	if true {\n'),
('a second session of the host is refused',P,IF,'			if other != port {\n'),
('a status that says nothing',L,'LoginDetailServiceUnavailable uint8 = 0x01','LoginDetailServiceUnavailable uint8 = 0x00'),
('the refusal has the answers of the negotiation',L,'	resp.DataSegment = nil\n',''),
('the option does not reach the sessions',T,'initiatorPorts{oneHost: cfg.OneHost, wait: cfg.SessionEndWait}','initiatorPorts{wait: cfg.SessionEndWait}'),
]
