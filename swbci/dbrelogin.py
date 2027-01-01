P='core/frontend/iscsi/initiator_port.go'; E='core/frontend/iscsi/session.go'; T='core/frontend/iscsi/target.go'
M=[
('the old session is not ended',P,'	before.end()\n','	_ = before\n'),
('the login does not wait',P,'	before.end()\n','	before.end()\n	if before != nil {\n		return leave, true\n	}\n'),
('the ISID does not count',E,'initiatorPort{r.InitiatorName, r.ISID}','initiatorPort{name: r.InitiatorName}'),
('the name does not count',E,'initiatorPort{r.InitiatorName, r.ISID}','initiatorPort{isid: r.ISID}'),
('the wait has no end',P,'	case <-limit.C:\n','	case <-make(chan struct{}):\n'),
('the next login does not take the place',P,'		state.next.turn <- false\n',''),
('a refused login keeps its place',P,'			state.next = nil\n',''),
('a discovery session takes the port',E,'		if neg.Done() && neg.Result().SessionType == SessionTypeNormal {\n			free := true\n','		if neg.Done() && s.ports != nil && neg.Result().SessionType != SessionTypeNormal {\n			r := neg.Result()\n			s.leavePort, _ = s.ports.take(initiatorPort{r.InitiatorName, r.ISID}, s.end)\n		}\n		if neg.Done() && neg.Result().SessionType == SessionTypeNormal {\n			free := true\n'),
('the commands of the old session go on',T,'	end := func() {\n		cancel()\n','	end := func() {\n'),
('the connection stays open',T,'		cancel()\n		_ = conn.Close()\n	}\n	// Close','		cancel()\n	}\n	// Close'),
]
