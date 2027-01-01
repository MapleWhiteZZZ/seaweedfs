F='core/host/volume/metrics.go'
M=[
('another volume is answered',F,'asked != "" && asked != id','asked == "" && asked == id'),
('anybody may ask',F,'	if !s.externalAccessAllowed() && !isLoopbackRemote(r.RemoteAddr) {\n','	if false {\n'),
('the classes are swapped',F,'float64(o.Retryable), "volume", id, "op", o.name, "class", "retryable"','float64(o.Permanent), "volume", id, "op", o.name, "class", "retryable"'),
]
