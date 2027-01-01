F='core/host/volume/attachment_gate.go'; H='core/host/volume/host.go'
M=[
('an older record is taken',F,' || r != nil && number < a.number',''),
('no heartbeat after a change',H,'		case <-h.attachment.changed:\n			send() // an attach waits for it\n',''),
('a late frontend gets no record',F,'	if a.known {\n		gate.SetAttachment(a.node, a.number)\n	}\n',''),
('a frontend without the gate reports 0',F,'	if !h.cfg.GatesAttachment {\n		return nil\n	}\n',''),
]
