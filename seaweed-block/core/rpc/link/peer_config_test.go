package link_test

import (
	"crypto/tls"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/auth/authtest"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

// Every volume host has a certificate of blockmaster's CA. Only one with
// blockmaster's own name is another blockmaster, at either end.
func TestOnlyABlockmasterIsAPeer(t *testing.T) {
	dir := t.TempDir()
	ca := authtest.NewCA(t, "ca")
	caPath := ca.WriteCA(t, dir)
	files := func(name string, l *authtest.Leaf) link.TLSFiles {
		cert, key := l.WriteFiles(t, dir, name)
		return link.TLSFiles{Cert: cert, Key: key, CA: caPath}
	}
	one := files("one", ca.IssueNamed(t, "blockmaster", time.Now().Add(time.Hour), "blockmaster", "a.example"))
	if _, err := link.PeerConfig(files("nameless", ca.IssueNamed(t, "blockmaster", time.Now().Add(time.Hour)))); err == nil || !strings.Contains(err.Error(), "no DNS name") {
		t.Fatalf("a certificate without a name: %v", err)
	}
	for _, c := range []struct {
		name string
		leaf *authtest.Leaf
		ok   bool
	}{
		{"its own certificate", nil, true},
		{"another one with its name", ca.IssueNamed(t, "blockmaster-2", time.Now().Add(time.Hour), "b.example", "blockmaster"), true},
		{"a volume host's", ca.IssueNamed(t, "blockmaster", time.Now().Add(time.Hour)), false},
		{"one with its second name only", ca.IssueNamed(t, "blockmaster", time.Now().Add(time.Hour), "a.example"), false},
		{"its name from another CA", authtest.NewCA(t, "ca").IssueNamed(t, "blockmaster", time.Now().Add(time.Hour), "blockmaster"), false},
	} {
		t.Run(c.name, func(t *testing.T) {
			own, err := link.PeerConfig(one)
			if err != nil {
				t.Fatal(err)
			}
			// The other end checks nothing, so that what fails is ours.
			other := &tls.Config{InsecureSkipVerify: true, ClientAuth: tls.RequireAnyClientCert}
			if c.leaf != nil {
				other.Certificates = []tls.Certificate{c.leaf.TLS}
			} else if other, err = link.PeerConfig(one); err != nil {
				t.Fatal(err)
			}
			if got := handshake(t, own, other); (got == nil) != c.ok {
				t.Errorf("it connects to us: %v, want ok=%v", got, c.ok)
			}
			if got := handshake(t, other, own); (got == nil) != c.ok {
				t.Errorf("we connect to it: %v, want ok=%v", got, c.ok)
			}
		})
	}
}

func handshake(t *testing.T, server, client *tls.Config) error {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	served := make(chan error, 1)
	go func() {
		c, err := l.Accept()
		if err != nil {
			served <- err
			return
		}
		defer c.Close()
		s := tls.Server(c, server)
		err = s.Handshake()
		if err == nil {
			_, err = s.Write([]byte("x"))
		}
		served <- err
	}()
	c, err := tls.Dial("tcp", l.Addr().String(), client)
	if err == nil {
		_, err = io.ReadFull(c, make([]byte, 1)) // TLS 1.3: the server's refusal comes after our handshake
		c.Close()
	}
	if serr := <-served; serr != nil {
		return serr
	}
	return err
}
