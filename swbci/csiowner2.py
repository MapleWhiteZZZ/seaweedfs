C='core/csi/controller.go'; K='core/csi/kubernetes_metadata.go'
M=[
('publishes do not wait for each other',C,'	defer unlock()\n','	unlock()\n'),
('the token of the start',K,'		req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))\n','		_ = token\n'),
('no token without the file',K,'	if token, err := os.ReadFile(t.path); err == nil {\n','	if token, _ := os.ReadFile(t.path); true {\n'),
('the token is not trimmed',K,'"Bearer "+strings.TrimSpace(string(token))','"Bearer "+string(token)'),
]
