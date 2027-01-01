F='core/host/master/node_attachment.go'; S='core/host/master/services.go'
M=[
('a late detach takes it from the next node',F,'node != "" && node != r.Node','false'),
('another node takes it over',F,'	case "":\n		return a.setLocked(volume, node)\n	default:','	case "", "node-a":\n		return a.setLocked(volume, node)\n	default:'),
('a repeated attach is a change',F,'	case node:\n		return nil\n','	case node:\n		return a.setLocked(volume, node)\n'),
('a detach without a record makes one',F,'r.Node == "" || node','node'),
('the count begins again after a restart',F,'	a.last = doc.Last\n','	a.last = uint64(len(doc.Volumes))\n'),
('a failed write is forgotten',F,'	if err := a.storeLocked(next.Number, volume, &next); err != nil {\n		return err\n	}\n','	_ = a.storeLocked(next.Number, volume, &next)\n'),
('a delete keeps the record',S,'		return s.host.nodes.forget(req.GetVolumeId())\n','		return nil\n'),
]
