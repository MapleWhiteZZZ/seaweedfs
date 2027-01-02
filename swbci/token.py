K='core/csi/kubernetes_metadata.go'
M=[
('the attachments keep the first token',K,'setToken(req, a.token, a.tokenFile)','setToken(req, a.token, "")'),
('the PVC resolver keeps the first token',K,'''	setToken(req, r.token, r.tokenFile)
	resp, err''','''	setToken(req, r.token, "")
	resp, err'''),
('the registrar keeps the first token',K,'''	setToken(req, r.token, r.tokenFile)
}''','''	setToken(req, r.token, "")
}'''),
('no file, no token',K,'	if start != "" {','	if _, err := os.Stat(file); err == nil {'),
('the line end is sent',K,'start = string(bytes.TrimSpace(b))','start = string(b)'),
]
