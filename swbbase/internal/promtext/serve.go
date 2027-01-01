package promtext

import (
	"net"
	"net/http"
	"time"
)

// Serve answers GET /metrics on ln with answer, and nothing else, until the
// server is closed. Other hosts may reach ln: each step of a connection has an
// end, and a request can ask for nothing but the text.
func Serve(ln net.Listener, answer http.HandlerFunc) *http.Server {
	const step = 5 * time.Second
	routes := http.NewServeMux()
	routes.HandleFunc("GET /metrics", answer)
	s := &http.Server{Handler: routes, ReadTimeout: step, WriteTimeout: step, MaxHeaderBytes: 16 << 10}
	go func() { _ = s.Serve(ln) }()
	return s
}
