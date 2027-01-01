N='core/host/master/node_attachment.go'
M=[
('the loaded file counts as stored',N,'max(a.last, doc.Last), true','max(a.last, doc.Last), false'),
('detach does not settle',N,'	if err := a.settleLocked(); err != nil {\n		return err\n	}\n	if r := a.vols[volume]','	if r := a.vols[volume]'),
('forget does not settle',N,'	if err := a.settleLocked(); err != nil {\n		return err\n	}\n	if _, had','	if _, had'),
]
