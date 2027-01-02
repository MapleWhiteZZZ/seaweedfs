H='core/frontend/iscsi/target.go'
M=[
('a session is counted after Close',H,'	case <-t.closed:\n		return false\n	default:\n		t.sessions.Add(1)\n','	case <-t.closed:\n		t.sessions.Add(1)\n		return true\n	default:\n		t.sessions.Add(1)\n'),
('the late connection stays open',H,'		if !t.addSession() {\n			_ = conn.Close()\n','		if !t.addSession() {\n'),
]
