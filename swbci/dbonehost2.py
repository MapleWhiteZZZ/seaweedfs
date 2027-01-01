P='core/launcher/k8s_renderer.go'
M=[
('every volume takes one host at a time',P,'		if plan.PVCName != "" {\n			// The CSI driver takes','		if true {\n			// The CSI driver takes'),
('no volume does',P,'		if plan.PVCName != "" {\n			// The CSI driver takes','		if false {\n			// The CSI driver takes'),
]
