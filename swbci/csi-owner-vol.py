F='core/host/volume/attachment_gate.go'; H='core/host/volume/host.go'
M=[
('another node with the same number is not taken',F,' && node == a.node',''),
('a lower number is not taken',F,'number == a.number && node == a.node','number >= a.number || a.known && number != 0 && number < a.number'),
('no heartbeat after a change',H,'		case <-h.attachment.changed:\n			send() // an attach waits for it\n',''),
('a late frontend gets no record',F,'	if a.known {\n		gate.SetAttachment(a.node, a.number)\n	}\n',''),
('a frontend without the gate reports 0',F,'	if !h.cfg.GatesAttachment {\n		return nil\n	}\n',''),
('the primary role does not wait',H,'		if fact.GetReplicaId() == h.cfg.ReplicaID {\n			if err := h.settleAttachment','		if false {\n			if err := h.settleAttachment'),
('the role comes after the time all the same',F,'			return errAttachmentNotSettled\n','			return nil\n'),
('the fact is applied in spite of the error',H,'h.settleAttachment(ctx); err != nil {\n				return err\n','h.settleAttachment(ctx); err != nil {\n'),
]
