// Package peers keeps the state of blockmaster on several hosts.
//
// Every change of blockmaster's stores goes through a Raft log before it is
// made on disk (package statelog). One of the peers leads, and only it runs a
// blockmaster, on its stores as files, as a single blockmaster does: a new
// leader writes the agreed state into its directories and starts on them. So a
// change of leader is a restart of blockmaster on another host. A peer that no
// longer leads exits: it cannot record a decision, so it must not make one.
//
// The other peers listen at blockmaster's address too, and pass what connects
// there on to the one that leads.
package peers

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	"go.etcd.io/bbolt"

	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

// MarkerFile is in the first store's directory of each peer. Those files are
// what blockmaster last had when this host led, maybe long ago.
const MarkerFile = "state-is-kept-by-peers"

// Config is one peer.
type Config struct {
	Self  string   // one of Peers
	Peers []string // host:port of each, in the same order on all hosts
	Dir   string   // the log of this peer
	Serve string   // host:port where this host's blockmaster listens when it leads
	// Stores are blockmaster's directories, by a name that is the same on all
	// peers.
	Stores map[string]string
	TLS    link.TLSFiles // none: plaintext, for peers on one host
	Logger *log.Logger

	tick  time.Duration                    // tests are faster
	raft  func(*raft.Config)               // tests are faster
	fatal func(format string, args ...any) // exits; tests replace it
}

func (c Config) validate() error {
	if !slices.Contains(c.Peers, c.Self) {
		return fmt.Errorf("peers: %q is not one of the peers %v", c.Self, c.Peers)
	}
	for i, p := range c.Peers {
		if h, port, err := net.SplitHostPort(p); err != nil || h == "" || port == "" {
			return fmt.Errorf("peers: %q is not host:port", p)
		}
		if slices.Contains(c.Peers[:i], p) {
			return fmt.Errorf("peers: %s is there twice", p)
		}
	}
	if len(c.Peers) == 2 {
		return errors.New("peers: two stop as soon as one of them is gone: give one or three")
	}
	return nil
}

// Peer is this host's part of the group.
type Peer struct {
	cfg     Config
	net     *network
	raft    *raft.Raft
	store   *raftboltdb.BoltStore
	machine *machine
	id      string
	had     bool                      // it was in a group before this start
	started atomic.Pointer[raft.Raft] // raft, for hello
	leads   chan bool                 // raft waits until each change is taken
	elected chan struct{}
	stop    chan struct{}
	done    sync.WaitGroup
	closing sync.Once
}

// Start takes this host's part. It returns before there is a leader.
func Start(cfg Config) (*Peer, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if cfg.Logger == nil {
		cfg.Logger = log.Default()
	}
	if cfg.fatal == nil {
		cfg.fatal = func(format string, args ...any) {
			cfg.Logger.Printf("blockmaster: FATAL: "+format, args...)
			os.Exit(1)
		}
	}
	if cfg.tick <= 0 {
		cfg.tick = time.Second
	}
	p := &Peer{cfg: cfg, machine: &machine{fatal: cfg.fatal}, leads: make(chan bool), elected: make(chan struct{}), stop: make(chan struct{})}
	if err := os.MkdirAll(cfg.Dir, 0o700); err != nil {
		return nil, fmt.Errorf("peers: %w", err)
	}
	var err error
	if p.store, err = raftboltdb.New(raftboltdb.Options{Path: filepath.Join(cfg.Dir, "log.db"), BoltOptions: &bbolt.Options{Timeout: time.Second}}); err != nil {
		return nil, fmt.Errorf("peers: open the log: %w", err)
	}
	if err = p.start(); err != nil {
		_ = p.Close()
		return nil, err
	}
	p.done.Add(1)
	go p.keepMembers()
	return p, nil
}

func (p *Peer) start() error {
	snaps, err := raft.NewFileSnapshotStoreWithLogger(p.cfg.Dir, 2, quiet())
	if err != nil {
		return fmt.Errorf("peers: snapshots: %w", err)
	}
	if p.had, err = raft.HasExistingState(p.store, p.store, snaps); err != nil {
		return fmt.Errorf("peers: read the log: %w", err)
	}
	if p.id, err = ownID(filepath.Join(p.cfg.Dir, "id"), p.had); err != nil {
		return err
	}
	marked, err := p.cfg.marked()
	if err != nil {
		return err
	}
	if !p.had && !marked && p.cfg.Self != p.cfg.Peers[0] {
		if files, err := p.cfg.readStores(); err != nil {
			return err
		} else if len(files) > 0 {
			return fmt.Errorf("peers: this host has the state of a blockmaster (%d files), and is not the first of the peers: only the first one's state is taken over. Put %s first, or empty its directories", len(files), p.cfg.Self)
		}
	}
	var t *tls.Config
	if p.cfg.TLS.Enabled() {
		if t, err = link.PeerConfig(p.cfg.TLS); err != nil {
			return fmt.Errorf("peers: %w", err)
		}
	}
	l, err := net.Listen("tcp", p.cfg.Self)
	if err != nil {
		return fmt.Errorf("peers: listen: %w", err)
	}
	p.net = newNetwork(l, t, p.hello)
	rc := raft.DefaultConfig()
	rc.LocalID = raft.ServerID(p.id)
	rc.Logger = quiet()
	// A new leader needs about one to two of these. The one before stops
	// within the lease, which must be the shorter.
	rc.HeartbeatTimeout, rc.ElectionTimeout, rc.LeaderLeaseTimeout = 2*time.Second, 2*time.Second, time.Second
	rc.TrailingLogs = 1024
	rc.NotifyCh = p.leads
	if p.cfg.raft != nil {
		p.cfg.raft(rc)
	}
	transport := raft.NewNetworkTransportWithConfig(&raft.NetworkTransportConfig{
		Stream: p.net, MaxPool: 3, Timeout: 5 * time.Second, Logger: quiet()})
	if p.raft, err = raft.NewRaft(rc, p.machine, p.store, p.store, snaps, transport); err != nil {
		return fmt.Errorf("peers: %w", err)
	}
	p.started.Store(p.raft)
	p.done.Add(1)
	go p.watch()
	return nil
}

// watch ends the process when this peer stops to lead. Raft goes on only when
// it has been told, so this peer cannot lead a second time on stores that miss
// what another one decided in between.
func (p *Peer) watch() {
	defer p.done.Done()
	for {
		select {
		case leads := <-p.leads:
			if leads {
				close(p.elected)
				continue
			}
			select {
			case <-p.stop: // Close gives the lead away
			default:
				p.cfg.fatal("peers: this host no longer leads: another one decides now")
			}
			return
		case <-p.stop:
			return
		}
	}
}

func quiet() hclog.Logger {
	return hclog.New(&hclog.LoggerOptions{Name: "blockmaster-peers", Level: hclog.Warn, Output: os.Stderr})
}

// ownID is this host's name in the group. It goes with the log: a host that
// lost its disk comes back under another name, so that the votes it has given
// and the entries it has confirmed are not counted on.
func ownID(path string, had bool) (string, error) {
	raw, err := os.ReadFile(path)
	if err == nil && len(raw) > 0 {
		return string(raw), nil
	}
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return "", fmt.Errorf("peers: %w", err)
	}
	if had {
		return "", fmt.Errorf("peers: %s is gone, but the log beside it is there", path)
	}
	id := rand.Text()
	if err := writeSynced(path, []byte(id)); err != nil {
		return "", fmt.Errorf("peers: %w", err)
	}
	return id, nil
}

func (p *Peer) hello() hello {
	r := p.started.Load()
	return hello{ID: p.id, HasState: p.had || r != nil && r.LastIndex() > 0}
}

// keepMembers forms the group, and while this peer leads, keeps its members
// the peers of the configuration.
func (p *Peer) keepMembers() {
	defer p.done.Done()
	for {
		select {
		case <-p.stop:
			return
		case <-time.After(p.cfg.tick):
		}
		switch {
		case p.raft.LastIndex() == 0:
			p.form()
		case p.raft.State() == raft.Leader && p.machine.now().Formed:
			p.admit()
		}
	}
}

// form starts a group of one, on the first peer and only when every other peer
// says that it has never been in one: a first peer that lost its disk waits
// for the others to take it back.
func (p *Peer) form() {
	if p.cfg.Self != p.cfg.Peers[0] {
		return
	}
	if marked, err := p.cfg.marked(); marked || err != nil {
		p.cfg.Logger.Printf("blockmaster: peers: this host's stores say that a group has its state, but the log of this peer is gone (%v): waiting for the others to take it back", err)
		return
	}
	for _, addr := range p.cfg.Peers[1:] {
		if h, err := p.net.ask(addr); err != nil || h.HasState {
			p.cfg.Logger.Printf("blockmaster: peers: not forming a group: %s: has_state=%v err=%v", addr, h.HasState, err)
			return
		}
	}
	self := raft.Server{ID: raft.ServerID(p.id), Address: raft.ServerAddress(p.cfg.Self)}
	if err := p.raft.BootstrapCluster(raft.Configuration{Servers: []raft.Server{self}}).Error(); err != nil {
		p.cfg.Logger.Printf("blockmaster: peers: form the group: %v", err)
	}
}

// admit makes one change of the members, if there is one to make.
func (p *Peer) admit() {
	f := p.raft.GetConfiguration()
	if f.Error() != nil {
		return
	}
	members := map[string]raft.ServerID{}
	for _, s := range f.Configuration().Servers {
		if !slices.Contains(p.cfg.Peers, string(s.Address)) {
			p.changed(string(s.Address), "left: it is not one of the peers any more", p.raft.RemoveServer(s.ID, f.Index(), p.cfg.tick*10))
			return
		}
		members[string(s.Address)] = s.ID
	}
	for _, addr := range p.cfg.Peers {
		if addr == p.cfg.Self {
			continue
		}
		h, err := p.net.ask(addr)
		id, is := members[addr]
		switch {
		case err != nil || is && h.ID == string(id):
		case is:
			p.changed(addr, "left: its log is gone, and it joins as a new one", p.raft.RemoveServer(id, f.Index(), p.cfg.tick*10))
			return
		default:
			p.changed(addr, "joined", p.raft.AddVoter(raft.ServerID(h.ID), raft.ServerAddress(addr), f.Index(), p.cfg.tick*10))
			return
		}
	}
}

func (p *Peer) changed(addr, what string, f raft.IndexFuture) {
	if err := f.Error(); err != nil {
		p.cfg.Logger.Printf("blockmaster: peers: %s not %s: %v", addr, what, err)
		return
	}
	p.cfg.Logger.Printf("blockmaster: peers: %s %s", addr, what)
}

// Lead returns when this peer leads and the stores' directories have the
// agreed state. From then on the peer must take every change (Commit), and the
// process ends when it no longer leads.
func (p *Peer) Lead(ctx context.Context) error {
	select {
	case <-p.elected:
	case <-ctx.Done():
		return ctx.Err()
	}
	e := entry{Serve: p.cfg.Serve}
	if !p.machine.now().Formed {
		// This peer forms the group, or has not read its log to the end yet:
		// then these files are not taken.
		files, err := p.cfg.readStores()
		if err != nil {
			return err
		}
		e.Form, e.Files = true, files
	}
	// When it is applied, so is the whole log before it.
	formed, err := p.apply(e)
	if err != nil {
		return fmt.Errorf("peers: %w", err)
	}
	if formed {
		p.cfg.Logger.Printf("blockmaster: peers: the group starts with the %d files of this host's stores", len(e.Files))
	}
	if err := p.cfg.writeStores(p.machine.now().Files); err != nil {
		return err
	}
	p.cfg.Logger.Printf("blockmaster: peers: this host leads")
	return nil
}

func (p *Peer) apply(e entry) (formed bool, err error) {
	raw, err := json.Marshal(e)
	if err != nil {
		return false, err
	}
	f := p.raft.Apply(raw, 10*time.Second)
	if err := f.Error(); err != nil {
		return false, err
	}
	formed, _ = f.Response().(bool)
	return formed, nil
}

// Commit puts changes of the stores into the log. It returns when they are on
// the disks of most peers. If that cannot be told, the process ends: the next
// leader may have them or not.
func (p *Peer) Commit(changes map[string][]byte) {
	files := make(map[string][]byte, len(changes))
	for path, content := range changes {
		name, ok := p.cfg.nameOf(path)
		if !ok {
			p.cfg.fatal("peers: %s is in none of the stores", path)
			return
		}
		files[name] = content
	}
	if _, err := p.apply(entry{Files: files}); err != nil {
		p.cfg.fatal("peers: a change of %v is not confirmed by most peers: %v", slices.Sorted(maps.Keys(files)), err)
	}
}

// Close leaves the group's work to the others: if this peer leads, another one
// takes over at once.
func (p *Peer) Close() error {
	var err error
	p.closing.Do(func() {
		close(p.stop)
		if p.raft != nil {
			if p.raft.State() == raft.Leader {
				_ = p.raft.LeadershipTransfer().Error() // the only one there is
			}
			err = p.raft.Shutdown().Error()
		}
		if p.net != nil {
			_ = p.net.Close()
		}
		p.done.Wait()
		if cerr := p.store.Close(); err == nil {
			err = cerr
		}
	})
	return err
}

// --- the stores as files

func (c Config) first() string {
	return c.Stores[slices.Min(slices.Collect(maps.Keys(c.Stores)))]
}

func (c Config) marked() (bool, error) { return Marked(c.first()) }

// Marked says whether a store's directory is a peer's: not the state itself.
func Marked(dir string) (bool, error) {
	_, err := os.Stat(filepath.Join(dir, MarkerFile))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

func (c Config) nameOf(path string) (string, bool) {
	for name, dir := range c.Stores {
		if rel, err := filepath.Rel(dir, path); err == nil && filepath.IsLocal(rel) {
			return name + "/" + filepath.ToSlash(rel), true
		}
	}
	return "", false
}

// readStores reads every record of the stores. Names that start with a dot
// (the lock) and temporary files are not records.
func (c Config) readStores() (map[string][]byte, error) {
	files := map[string][]byte{}
	for _, dir := range c.Stores {
		err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
			if errors.Is(err, fs.ErrNotExist) && path == dir {
				return filepath.SkipDir
			}
			if err != nil || d.IsDir() {
				return err
			}
			if n := d.Name(); strings.HasPrefix(n, ".") || strings.HasSuffix(n, ".tmp") || n == MarkerFile {
				return nil
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			name, _ := c.nameOf(path)
			files[name] = raw
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("peers: read the stores: %w", err)
		}
	}
	return files, nil
}

// writeStores makes the stores' directories those files. They need no sync:
// the next leader, this host too, writes them again.
func (c Config) writeStores(files map[string][]byte) error {
	old, err := c.readStores()
	if err != nil {
		return err
	}
	fail := func(err error) error { return fmt.Errorf("peers: write the stores: %w", err) }
	if err := os.MkdirAll(c.first(), 0o755); err != nil {
		return fail(err)
	}
	// Before the first change: a blockmaster without peers must not start on
	// these directories.
	if marked, err := c.marked(); err != nil {
		return fail(err)
	} else if !marked {
		if err := writeSynced(filepath.Join(c.first(), MarkerFile), []byte("The state of this blockmaster is kept by several peers (--peers). These files are what it was when this host last led.\n")); err != nil {
			return fail(err)
		}
	}
	path := func(name string) string {
		store, rel, _ := strings.Cut(name, "/")
		return filepath.Join(c.Stores[store], filepath.FromSlash(rel))
	}
	for name := range old {
		if _, ok := files[name]; !ok {
			if err := os.Remove(path(name)); err != nil {
				return fail(err)
			}
		}
	}
	for name, content := range files {
		store, _, _ := strings.Cut(name, "/")
		if c.Stores[store] == "" {
			return fail(fmt.Errorf("the peers have files of a store %q that this host does not have", store))
		}
		if have, ok := old[name]; ok && string(have) == string(content) {
			continue
		}
		if err := os.MkdirAll(filepath.Dir(path(name)), 0o755); err != nil {
			return fail(err)
		}
		if err := os.WriteFile(path(name), content, 0o644); err != nil {
			return fail(err)
		}
	}
	return nil
}

func writeSynced(path string, content []byte) error {
	temp := path + ".tmp"
	f, err := os.OpenFile(temp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	_, err = f.Write(content)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(temp, path)
	}
	if err != nil {
		return err
	}
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
