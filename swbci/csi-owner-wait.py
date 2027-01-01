F='core/host/master/node_attachment.go'; S='core/host/master/services.go'
M=[
('the attach does not wait',F,'		if s.attachmentInForce(volume, r.Number) {','		if true {'),
('any number will do',F,'*slot.AttachmentInForce == number','true'),
('the stream does not wake',F,'	a.last, a.vols[volume] = next.Number, next\n	a.notifyLocked(volume)\n','	a.last, a.vols[volume] = next.Number, next\n'),
('the fact does not carry it',S,'		AttachedNode:       s.host.nodes.wire(info.VolumeID),\n',''),
('a detach during the attach is not seen',F,'		if r.Node != node {','		if false {'),
]
