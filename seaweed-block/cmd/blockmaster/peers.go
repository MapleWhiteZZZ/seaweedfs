package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"

	"github.com/seaweedfs/seaweed-block/core/host/master"
	"github.com/seaweedfs/seaweed-block/core/peers"
	"github.com/seaweedfs/seaweed-block/core/statelog"
)

func (f *flags) validatePeers() error {
	if f.peers == "" {
		if f.peerSelf != "" || f.peerDir != "" {
			return errors.New("--peer-self and --peer-dir need --peers")
		}
		return nil
	}
	if f.peerDir == "" {
		return errors.New("--peers needs --peer-dir")
	}
	if f.lifecycleStore == "" {
		return errors.New("--peers needs --lifecycle-store")
	}
	if f.workspaceRPC {
		// Its leases are renewed without a record: a blockmaster that does
		// not know yet that another one leads could renew one.
		return errors.New("--peers cannot be combined with --workspace-rpc")
	}
	if f.peerSelf == "" {
		self, err := ownPeer(strings.Split(f.peers, ","))
		if err != nil {
			return err
		}
		f.peerSelf = self
	}
	if !f.auth.enabled() {
		if err := master.ValidateControlListen("peer-self", f.peerSelf); err != nil {
			return fmt.Errorf("%w; peers on several hosts need mutual TLS (--tls-cert, --tls-key, --tls-client-ca, --role-file)", err)
		}
	}
	if _, port, err := net.SplitHostPort(f.listen); err != nil || port == "0" {
		return fmt.Errorf("--peers needs a --listen with a port: the other peers pass connections on to it (got %q)", f.listen)
	}
	return nil
}

// ownPeer is the one of peers whose address this host has.
func ownPeer(list []string) (string, error) {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return "", fmt.Errorf("--peer-self: %w", err)
	}
	var own []string
	for _, p := range list {
		host, _, _ := net.SplitHostPort(p)
		if ip := net.ParseIP(host); ip != nil && slices.ContainsFunc(addrs, func(a net.Addr) bool {
			n, ok := a.(*net.IPNet)
			return ok && n.IP.Equal(ip)
		}) {
			own = append(own, p)
		}
	}
	if len(own) != 1 {
		return "", fmt.Errorf("--peer-self is needed: this host has the addresses of %d of --peers %v", len(own), list)
	}
	return own[0], nil
}

// serveAddr is where the other peers reach this host's blockmaster.
func (f flags) serveAddr() string {
	host, port, _ := net.SplitHostPort(f.listen)
	if ip := net.ParseIP(host); host == "" || ip != nil && ip.IsUnspecified() {
		host, _, _ = net.SplitHostPort(f.peerSelf)
	}
	return net.JoinHostPort(host, port)
}

// runWithPeers runs blockmaster when this host leads. Without --peers it
// always does.
func runWithPeers(f flags) int {
	if f.peers == "" {
		if marked, err := peers.Marked(f.authorityStore); err != nil || marked {
			fmt.Fprintf(os.Stderr, "blockmaster: FATAL: reason=state_kept_by_peers: %s has what blockmaster had when this host last led, maybe long ago (err=%v): start with --peers. To run a single blockmaster again, stop all peers, take the host that led last, and remove %s there\n", f.authorityStore, err, peers.MarkerFile)
			return 78
		}
		return run(f)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	l, err := net.Listen("tcp", f.listen)
	if err != nil {
		fmt.Fprintln(os.Stderr, "blockmaster:", err)
		return 1
	}
	p, err := peers.Start(peers.Config{
		Self: f.peerSelf, Peers: strings.Split(f.peers, ","), Dir: f.peerDir, Serve: f.serveAddr(), TLS: f.auth.files(),
		Stores: map[string]string{"authority": f.authorityStore, "lifecycle": f.lifecycleStore},
	})
	if err != nil {
		_ = l.Close()
		fmt.Fprintln(os.Stderr, "blockmaster:", err)
		return 1
	}
	defer p.Close()
	forward := p.Forward(l)
	err = p.Lead(ctx)
	forward.Stop()
	if ctx.Err() != nil {
		return 0
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "blockmaster:", err)
		return 1
	}
	cancel() // run has its own
	statelog.Use(p.Commit)
	return run(f)
}
