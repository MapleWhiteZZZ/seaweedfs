H='core/host/master/iscsi_portal.go'
M=[
('any target name of the volume will do',H,'		if f.IQN == name {\n','		if f.IQN != "" {\n'),
('a volume without nodes is unknown',H,'			_, known = stores.Volumes.GetVolume(volumeID) // it has no nodes yet\n','			known = false\n'),
('every name is known',H,'		return "", known\n	}\n	// Never','		return "", true\n	}\n	// Never'),
]
