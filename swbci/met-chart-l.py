F='core/launcher/k8s_renderer.go'
M=[
('no listener without the status endpoint',F,'if cfg.EnableStatus || cfg.Metrics {','if cfg.EnableStatus {'),
('Prometheus is sent to another port',F,'"prometheus.io/port": strconv.Itoa(port)}','"prometheus.io/port": strconv.Itoa(port + 1)}'),
('every pod is a target',F,'		if cfg.Metrics {\n			podAnnotations','		if true {\n			podAnnotations'),
]
