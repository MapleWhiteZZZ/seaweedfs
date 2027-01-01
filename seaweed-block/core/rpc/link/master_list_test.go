package link_test

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/test/bufconn"

	"github.com/seaweedfs/seaweed-block/core/auth/authtest"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

// Three blockmaster hosts, each with a certificate of its own name. One has no
// power: nothing answers there. The link uses one that does, and the next when
// that one is gone too. A list with an address without a port is refused.
func TestAListOfBlockmastersUsesOneThatAnswers(t *testing.T) {
	ca, dir := authtest.NewCA(t, "ca"), t.TempDir()
	files := func(name string) link.TLSFiles {
		cert, key := ca.IssueNamed(t, name, time.Now().Add(time.Hour), name).WriteFiles(t, dir, name)
		return link.TLSFiles{Cert: cert, Key: key, CA: ca.WriteCA(t, dir)}
	}
	listeners, servers := map[string]*bufconn.Listener{}, map[string]*grpc.Server{}
	for _, name := range []string{"b.example", "c.example"} {
		creds, err := link.ServerCredentials(files(name))
		if err != nil {
			t.Fatal(err)
		}
		srv := link.NewServer(link.ServerConfig{}, creds)
		healthpb.RegisterHealthServer(srv, health.NewServer())
		l := bufconn.Listen(1 << 16)
		go func() { _ = srv.Serve(l) }()
		defer srv.Stop()
		listeners[name+":9333"], servers[name] = l, srv
	}
	dial := grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
		if l := listeners[addr]; l != nil {
			return l.DialContext(ctx)
		}
		<-ctx.Done() // no power
		return nil, ctx.Err()
	})
	client, err := link.ClientCredentials(files("s1"), "")
	if err != nil {
		t.Fatal(err)
	}
	conn, err := link.DialMaster("a.example:9333,b.example:9333,c.example:9333", client, append(link.MasterReconnect(), dial)...)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	heartbeat := func() error {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		var err error
		for ctx.Err() == nil { // a call that was under way when the host went is lost
			if _, err = healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{}, grpc.WaitForReady(true)); err == nil {
				return nil
			}
		}
		return errors.Join(ctx.Err(), err)
	}
	if err := heartbeat(); err != nil {
		t.Fatalf("with one host of three without power: %v", err)
	}
	servers["b.example"].Stop()
	if err := heartbeat(); err != nil {
		t.Fatalf("with two hosts of three gone: %v", err)
	}
	if _, err := link.DialMaster("b.example:9333,c.example", client); err == nil || !strings.Contains(err.Error(), `"c.example"`) {
		t.Fatalf("an address without a port: %v, want it named", err)
	}
}
