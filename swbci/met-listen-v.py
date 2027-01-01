F='core/host/volume/metrics.go'
M=[
('the listener is for loopback too',F,'promtext.Serve(ln, s.answerMetrics)','promtext.Serve(ln, s.handleMetrics)'),
('the status route is for everyone',F,'	if s.observerAllowed(w, r) {\n		s.answerMetrics(w, r)\n	}\n','	s.answerMetrics(w, r)\n'),
]
