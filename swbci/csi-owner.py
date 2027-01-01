F='core/host/master/node_attachment.go'; S='core/host/master/services.go'
M=[
('a late detach takes it from the next node',F,'node != "" && node != r.Node','false'),
('another node takes it over',F,'	case "":\n','	case "", "node-a":\n'),
('a repeated attach is a change',F,'	case node:\n		return node, nil\n','	case node:\n		return node, a.setLocked(volume, node)\n'),
('a detach without a record makes one',F,'r.Node == "" || node','node'),
('the count begins again after a restart',F,'	a.last = max(a.last, doc.Last)\n','	a.last = uint64(len(doc.Volumes))\n'),
('a failed write is forgotten',F,'			a.unsure = true\n			return err\n','			a.unsure = true\n'),
('the disk may differ after a failed write',F,'			a.unsure = true\n',''),
('the clock alone makes the numbers',F,'max(a.last, doc.Last)','a.last'),
('a lost file begins at 1',F,'last: uint64(time.Now().UnixMicro()), ',''),
('a late attach counts',F,'	if ctx.Err() != nil {\n		// The caller has given up, and may have detached','	if false {\n		// The caller has given up, and may have detached'),
('a late detach counts',F,'	if ctx.Err() != nil {\n		// The caller has given up, and may have attached','	if false {\n		// The caller has given up, and may have attached'),
('a delete keeps the record',S,'		return s.host.nodes.forget(req.GetVolumeId())\n','		return nil\n'),
]
