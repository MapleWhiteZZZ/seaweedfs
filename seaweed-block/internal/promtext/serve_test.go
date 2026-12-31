package promtext

import (
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// Other hosts may reach this listener: it answers one question.
func TestServeAnswersOnlyAScrape(t *testing.T) {
	ln := waits.Listen(t)
	at := "http://" + ln.Addr().String()
	s := Serve(ln, func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("a 1\n")) })
	defer s.Close()
	for _, c := range []struct {
		method, path string
		code         int
		body         string
	}{
		{"GET", "/metrics", http.StatusOK, "a 1\n"},
		{"POST", "/metrics", http.StatusMethodNotAllowed, "Method Not Allowed\n"},
		{"GET", "/status", http.StatusNotFound, "404 page not found\n"},
		{"GET", "/", http.StatusNotFound, "404 page not found\n"},
	} {
		r, err := http.NewRequest(c.method, at+c.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		a, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(a.Body)
		_ = a.Body.Close()
		if err != nil || a.StatusCode != c.code || string(body) != c.body {
			t.Errorf("%s %s: %d %q, %v; want %d %q", c.method, c.path, a.StatusCode, body, err, c.code, c.body)
		}
	}
	half, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer half.Close()
	if err := half.SetReadDeadline(time.Now().Add(20 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(half, "GET /metrics HTTP/1.1\r\n"); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(half); err != nil {
		t.Errorf("a request that never ends is still open: %v", err)
	}
	_ = s.Close()
	if a, err := http.Get(at + "/metrics"); err == nil {
		_ = a.Body.Close()
		t.Error("answers after Close")
	}
}
