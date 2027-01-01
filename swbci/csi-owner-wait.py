F='core/host/master/node_attachment.go'; S='core/host/master/services.go'
M=[
('the attach does not wait',F,'		if s.attachmentInForce(volume, r.Number) {','		if true {'),
('any number will do',F,'*slot.AttachmentInForce == number','true'),
('the stream does not wake',F,'	if err := a.storeLocked(next, vols); err != nil {\n		return err\n	}\n	a.notifyLocked(volume)\n','	if err := a.storeLocked(next, vols); err != nil {\n		return err\n	}\n'),
('the fact does not carry it',S,'	if s.host.nodes != nil {','	if false {'),
('a detach during the attach is not seen',F,'		if r.Node != node {','		if false {'),
]
