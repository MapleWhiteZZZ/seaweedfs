package peers

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"maps"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"

	"github.com/seaweedfs/seaweed-block/core/auth/authtest"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
	"github.com/seaweedfs/seaweed-block/internal/weedtest"
)

type host struct {
	t     *testing.T
	cfg   Config
	p     *Peer
	fatal chan string
}

// newHosts are n peers on loopback, not started.
func newHosts(t *testing.T, n int) []*host {
	t.Helper()
	var addrs []string
	for range n {
		addrs = append(addrs, freeAddr(t))
	}
	hosts := make([]*host, n)
	for i := range hosts {
		root := t.TempDir()
		hosts[i] = &host{t: t, cfg: Config{Self: addrs[i], Peers: addrs, Dir: filepath.Join(root, "peer"), Serve: fmt.Sprintf("serve-%d:1", i),
			Stores: map[string]string{"authority": filepath.Join(root, "authority"), "lifecycle": filepath.Join(root, "lifecycle")}}}
	}
	return hosts
}

func freeAddr(t *testing.T) string {
	t.Helper()
	for {
		l := waits.Listen(t)
		_ = l.Close()
		if a := l.Addr().(*net.TCPAddr); weedtest.Claim(a.Port) {
			return a.String()
		}
	}
}

func (h *host) start() error {
	h.t.Helper()
	h.fatal = make(chan string, 16)
	cfg, fatal := h.cfg, h.fatal
	cfg.Logger = log.New(testLog{h.t, cfg.Serve}, "", 0)
	cfg.tick = 50 * time.Millisecond
	cfg.fatal = func(format string, args ...any) {
		select {
		case fatal <- fmt.Sprintf(format, args...):
		default:
		}
	}
	if cfg.raft == nil {
		cfg.raft = fast
	}
	p, err := Start(cfg)
	if err != nil {
		return err
	}
	h.p = p
	h.t.Cleanup(func() { h.kill() })
	return nil
}

func fast(c *raft.Config) {
	c.HeartbeatTimeout, c.ElectionTimeout, c.LeaderLeaseTimeout, c.CommitTimeout = 300*time.Millisecond, 300*time.Millisecond, 200*time.Millisecond, 5*time.Millisecond
}

type testLog struct {
	t    *testing.T
	name string
}

func (l testLog) Write(b []byte) (int, error) {
	fmt.Fprintf(os.Stderr, "%s %s: %s", l.t.Name(), l.name, b)
	return len(b), nil
}

// kill ends the peer as a power cut does: it says nothing to the others.
func (h *host) kill() {
	if h.p == nil {
		return
	}
	p := h.p
	h.p = nil
	p.closing.Do(func() {
		close(p.stop)
		_ = p.raft.Shutdown().Error()
		_ = p.net.Close()
		p.done.Wait()
		_ = p.store.Close()
	})
}

func startAll(t *testing.T, hosts ...*host) {
	t.Helper()
	for _, h := range hosts {
		if err := h.start(); err != nil {
			t.Fatal(err)
		}
	}
}

// leader waits until one of hosts leads.
func leader(t *testing.T, hosts ...*host) *host {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	type result struct {
		h   *host
		err error
	}
	c := make(chan result, len(hosts))
	for _, h := range hosts {
		p := h.p
		go func() { c <- result{h, p.Lead(ctx)} }()
	}
	r := <-c
	cancel()
	for range len(hosts) - 1 {
		<-c
	}
	if r.err != nil {
		t.Fatalf("no leader: %v", r.err)
	}
	return r.h
}

// members waits until the group has exactly hosts.
func members(t *testing.T, lead *host, hosts ...*host) {
	t.Helper()
	want := map[string]string{}
	for _, h := range hosts {
		want[h.cfg.Self] = h.p.id
	}
	eventually(t, fmt.Sprintf("members %v", want), func() bool {
		f := lead.p.raft.GetConfiguration()
		if f.Error() != nil {
			return false
		}
		have := map[string]string{}
		for _, s := range f.Configuration().Servers {
			have[string(s.Address)] = string(s.ID)
		}
		return maps.Equal(have, want)
	})
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if err := waits.Poll(ctx, what, 10*time.Millisecond, func(context.Context) (bool, error) { return ok(), nil }); err != nil {
		t.Fatal(err)
	}
}

func put(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func (h *host) path(store, name string) string { return filepath.Join(h.cfg.Stores[store], name) }

// change is what a store does.
func (h *host) change(store, name, content string) {
	h.t.Helper()
	h.p.Commit(map[string][]byte{h.path(store, name): []byte(content)})
	h.calm()
	put(h.t, h.path(store, name), content)
}

func (h *host) calm() {
	h.t.Helper()
	select {
	case m := <-h.fatal:
		h.t.Fatalf("%s: %s", h.cfg.Serve, m)
	default:
	}
}

func (h *host) wantFiles(want map[string]string) {
	h.t.Helper()
	files, err := h.cfg.readStores()
	if err != nil {
		h.t.Fatal(err)
	}
	have := map[string]string{}
	for name, content := range files {
		have[name] = string(content)
	}
	if !maps.Equal(have, want) {
		h.t.Fatalf("%s has the files %v, want %v", h.cfg.Serve, have, want)
	}
}

func without(hosts []*host, h *host) []*host {
	var out []*host
	for _, o := range hosts {
		if o != h {
			out = append(out, o)
		}
	}
	return out
}

// The stores of a single blockmaster become those of a group, and stay what
// they were at each change of the leader, through an unclean stop of it.
func TestTheNextLeaderHasEveryChange(t *testing.T) {
	t.Parallel()
	hosts := newHosts(t, 3)
	put(t, hosts[0].path("authority", "v1.json"), "one")
	put(t, hosts[0].path("lifecycle", "volumes/v1.json"), "spec")
	put(t, hosts[0].path("authority", ".sparrow-authority-lock"), "pid")
	put(t, hosts[0].path("authority", "v1.json.tmp"), "torn")
	startAll(t, hosts...)
	lead := leader(t, hosts...)
	if lead != hosts[0] {
		t.Fatalf("%s leads first, and not the host with the state", lead.cfg.Serve)
	}
	members(t, lead, hosts...)
	want := map[string]string{"authority/v1.json": "one", "lifecycle/volumes/v1.json": "spec"}
	lead.wantFiles(want)

	for i := range 4 {
		lead.change("authority", "v1.json", fmt.Sprint("epoch ", i))
		lead.change("lifecycle", fmt.Sprintf("volumes/n%d.json", i), "")
		want["authority/v1.json"], want[fmt.Sprintf("lifecycle/volumes/n%d.json", i)] = fmt.Sprint("epoch ", i), ""
		if i > 0 {
			gone := fmt.Sprintf("volumes/n%d.json", i-1)
			lead.p.Commit(map[string][]byte{lead.path("lifecycle", gone): nil})
			delete(want, "lifecycle/"+gone)
		}
		// Not in the log: the host stopped before the change was confirmed.
		put(t, lead.path("authority", "v1.json"), "of the past")
		put(t, lead.path("authority", "other.json"), "of the past")
		old := lead
		old.kill()
		lead = leader(t, without(hosts, old)...)
		lead.wantFiles(want)
		startAll(t, old)
		members(t, lead, hosts...)
		if marked, err := Marked(lead.cfg.Stores["authority"]); !marked || err != nil {
			t.Fatalf("the stores of %s do not say that they are a peer's (%v)", lead.cfg.Serve, err)
		}
	}
}

// All stop at once and start again: the state is what it was.
func TestThePeersStartAgainTogether(t *testing.T) {
	t.Parallel()
	hosts := newHosts(t, 3)
	startAll(t, hosts...)
	lead := leader(t, hosts...)
	members(t, lead, hosts...)
	lead.change("authority", "v1.json", "one")
	for _, h := range hosts {
		h.kill()
	}
	startAll(t, hosts...)
	leader(t, hosts...).wantFiles(map[string]string{"authority/v1.json": "one"})
}

// Peers that are new do not start a group without the first one: it may have
// the state of a blockmaster.
func TestOnlyTheFirstPeerFormsAGroup(t *testing.T) {
	t.Parallel()
	hosts := newHosts(t, 3)
	put(t, hosts[0].path("authority", "v1.json"), "one")
	startAll(t, hosts[1:]...)
	ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
	defer cancel()
	if err := hosts[1].p.Lead(ctx); err == nil {
		t.Fatal("a group without the first peer")
	}
	// Nor does the first one before it has asked all the others.
	hosts[2].kill()
	startAll(t, hosts[0])
	ctx, cancel = context.WithTimeout(t.Context(), 1500*time.Millisecond)
	defer cancel()
	if err := hosts[0].p.Lead(ctx); err == nil {
		t.Fatal("the first peer formed a group, and one of the others did not say that it is new")
	}
	startAll(t, hosts[2])
	leader(t, hosts...).wantFiles(map[string]string{"authority/v1.json": "one"})
}

// The first peer has lost its log, or all it had, and the others have no
// leader now: it must not form a second group.
func TestAFirstPeerWithoutItsLogFormsNoGroup(t *testing.T) {
	t.Parallel()
	t.Run("the others were in one", func(t *testing.T) {
		hosts := newHosts(t, 3)
		startAll(t, hosts...)
		members(t, leader(t, hosts...), hosts...)
		for _, h := range hosts {
			h.kill()
		}
		first := newHosts(t, 1)[0]
		first.cfg.Self, first.cfg.Peers = hosts[0].cfg.Self, hosts[0].cfg.Peers
		for _, h := range hosts[1:] {
			h.cfg.raft = func(c *raft.Config) {
				fast(c)
				c.HeartbeatTimeout, c.ElectionTimeout = time.Minute, time.Minute
			}
		}
		startAll(t, hosts[1], hosts[2], first)
		first.formsNoGroup()
	})
	t.Run("its stores say that they were", func(t *testing.T) {
		hosts := newHosts(t, 3)
		put(t, filepath.Join(hosts[0].cfg.first(), MarkerFile), "x")
		startAll(t, hosts...)
		hosts[0].formsNoGroup()
	})
}

func (h *host) formsNoGroup() {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(h.t.Context(), 1500*time.Millisecond)
	defer cancel()
	if err := h.p.Lead(ctx); err == nil {
		h.t.Fatal("it formed a group")
	}
}

func TestOnlyTheFirstEntryFormsTheGroup(t *testing.T) {
	t.Parallel()
	m := &machine{fatal: t.Fatalf}
	apply := func(e entry) bool {
		raw, err := json.Marshal(e)
		if err != nil {
			t.Fatal(err)
		}
		return m.Apply(&raft.Log{Data: raw}).(bool)
	}
	if !apply(entry{Form: true, Files: map[string][]byte{"a": []byte("1")}}) {
		t.Fatal("the first one does not")
	}
	before := m.now()
	if apply(entry{Files: map[string][]byte{"a": []byte("2")}}) || apply(entry{Form: true, Files: map[string][]byte{"a": []byte("1"), "b": nil}}) {
		t.Fatal("a later one does")
	}
	if got := string(m.now().Files["a"]); got != "2" {
		t.Fatalf("a=%s: the files of a later one are taken", got)
	}
	if got := string(before.Files["a"]); got != "1" {
		t.Fatalf("a=%s: a state that was given out has changed", got)
	}
}

// The first peer comes back with an empty disk. It must not form a second
// group; the others take it back as a new member, and its old vote is gone.
func TestAPeerThatLostItsDiskJoinsAgain(t *testing.T) {
	t.Parallel()
	for _, stores := range []string{"its stores too", "not its stores"} {
		t.Run(stores, func(t *testing.T) {
			hosts := newHosts(t, 3)
			startAll(t, hosts...)
			lead := leader(t, hosts...)
			members(t, lead, hosts...)
			lead.change("authority", "v1.json", "one")
			first, id := hosts[0], hosts[0].p.id
			first.kill()
			lost := []string{first.cfg.Dir}
			if stores == "its stores too" {
				lost = append(lost, first.cfg.Stores["authority"], first.cfg.Stores["lifecycle"])
			}
			for _, dir := range lost {
				if err := os.RemoveAll(dir); err != nil {
					t.Fatal(err)
				}
			}
			startAll(t, first)
			lead = leader(t, hosts[1:]...)
			members(t, lead, hosts...)
			if first.p.id == id {
				t.Fatal("the host has its old name again, without its old log")
			}
			lead.change("authority", "v1.json", "two")
			lead.kill()
			leader(t, without(hosts, lead)...).wantFiles(map[string]string{"authority/v1.json": "two"})
		})
	}
}

// A host is replaced by another one in the list of peers.
func TestAPeerIsReplacedByAnotherHost(t *testing.T) {
	t.Parallel()
	hosts := newHosts(t, 4)
	all := hosts[0].cfg.Peers
	for _, h := range hosts {
		h.cfg.Peers = all[:3]
	}
	startAll(t, hosts[:3]...)
	lead := leader(t, hosts[:3]...)
	members(t, lead, hosts[:3]...)
	lead.change("authority", "v1.json", "one")
	hosts[2].kill()
	hosts[3].cfg.Peers = []string{all[0], all[1], all[3]}
	startAll(t, hosts[3])
	for _, h := range hosts[:2] {
		h.kill()
		h.cfg.Peers = hosts[3].cfg.Peers
	}
	startAll(t, hosts[0], hosts[1])
	now := []*host{hosts[0], hosts[1], hosts[3]}
	lead = leader(t, hosts[0], hosts[1])
	members(t, lead, now...)
	lead.kill()
	leader(t, without(now, lead)...).wantFiles(map[string]string{"authority/v1.json": "one"})
}

// A peer that is new, or was away for long, gets the state and not each change.
func TestAPeerGetsTheStateFromASnapshot(t *testing.T) {
	t.Parallel()
	hosts := newHosts(t, 3)
	for _, h := range hosts {
		h.cfg.raft = func(c *raft.Config) { fast(c); c.TrailingLogs = 1 }
	}
	startAll(t, hosts...)
	lead := leader(t, hosts...)
	members(t, lead, hosts...)
	away := without(hosts, lead)[0]
	away.kill()
	want := map[string]string{}
	for i := range 20 {
		lead.change("authority", fmt.Sprintf("v%d.json", i), fmt.Sprint(i))
		want[fmt.Sprintf("authority/v%d.json", i)] = fmt.Sprint(i)
	}
	lead.p.Commit(map[string][]byte{lead.path("authority", "v3.json"): nil})
	delete(want, "authority/v3.json")
	if err := lead.p.raft.Snapshot().Error(); err != nil {
		t.Fatal(err)
	}
	startAll(t, away)
	eventually(t, "the peer that was away has the state", func() bool { return len(away.p.machine.now().Files) == len(want) })
	var other *host
	for _, h := range hosts {
		if h != lead && h != away {
			other = h
		}
	}
	// It and the old leader are left: whichever leads has the state.
	other.kill()
	lead.kill()
	startAll(t, lead)
	leader(t, lead, away).wantFiles(want)
}

// A leader without the others neither confirms a change nor stays one.
func TestALeaderAloneStops(t *testing.T) {
	t.Parallel()
	hosts := newHosts(t, 3)
	startAll(t, hosts...)
	lead := leader(t, hosts...)
	members(t, lead, hosts...)
	for _, h := range without(hosts, lead) {
		h.kill()
	}
	lead.p.Commit(map[string][]byte{lead.path("authority", "v1.json"): []byte("one")})
	seen := []string{<-lead.fatal}
	select {
	case m := <-lead.fatal:
		seen = append(seen, m)
	case <-time.After(5 * time.Second):
	}
	all := strings.Join(seen, "; ")
	if !strings.Contains(all, "[authority/v1.json] is not confirmed") || !strings.Contains(all, "no longer leads") {
		t.Fatalf("it ended for: %s", all)
	}
}

// A planned stop of the leader does not wait for the others to miss it.
func TestAPlannedStopHandsOver(t *testing.T) {
	t.Parallel()
	hosts := newHosts(t, 3)
	for _, h := range hosts {
		h.cfg.raft = func(c *raft.Config) {
			fast(c)
			c.HeartbeatTimeout, c.ElectionTimeout = 5*time.Second, 5*time.Second
		}
	}
	startAll(t, hosts...)
	lead := leader(t, hosts...)
	members(t, lead, hosts...)
	lead.change("authority", "v1.json", "one")
	start := time.Now()
	if err := lead.p.Close(); err != nil {
		t.Fatal(err)
	}
	lead.calm()
	leader(t, without(hosts, lead)...).wantFiles(map[string]string{"authority/v1.json": "one"})
	if d := time.Since(start); d > 4*time.Second {
		t.Fatalf("the next one leads after %s", d)
	}
}

func TestOneHostAloneIsAGroup(t *testing.T) {
	t.Parallel()
	hosts := newHosts(t, 1)
	put(t, hosts[0].path("authority", "v1.json"), "one")
	startAll(t, hosts...)
	leader(t, hosts...).change("authority", "v2.json", "two")
	hosts[0].kill()
	startAll(t, hosts...)
	leader(t, hosts...).wantFiles(map[string]string{"authority/v1.json": "one", "authority/v2.json": "two"})
}

func TestConfigurationsThatAreRefused(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, want string
		change     func(hosts []*host)
	}{
		{"two peers", "two stop as soon as one", func(h []*host) { h[1].cfg.Peers = h[1].cfg.Peers[:2] }},
		{"a peer twice", "is there twice", func(h []*host) {
			h[1].cfg.Peers = []string{h[0].cfg.Self, h[1].cfg.Self, h[0].cfg.Self}
		}},
		{"not one of them", "is not one of the peers", func(h []*host) { h[1].cfg.Self = "127.0.0.1:1" }},
		{"no port", "is not host:port", func(h []*host) { h[1].cfg.Peers = append([]string{"a"}, h[1].cfg.Self, h[2].cfg.Self) }},
		{"a second host with a state", "has the state of a blockmaster (1 files)", func(h []*host) { put(t, h[1].path("lifecycle", "nodes/a.json"), "a") }},
		{"a log without its name", "id is gone", func(h []*host) {
			h[1].cfg.Peers = []string{h[1].cfg.Self}
			startAll(t, h[1])
			leader(t, h[1])
			h[1].kill()
			if err := os.Remove(filepath.Join(h[1].cfg.Dir, "id")); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			hosts := newHosts(t, 3)
			c.change(hosts)
			if err := hosts[1].start(); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("err=%v, want %q", err, c.want)
			}
		})
	}
}

func TestACommitOutsideTheStoresEnds(t *testing.T) {
	t.Parallel()
	hosts := newHosts(t, 1)
	startAll(t, hosts...)
	h := leader(t, hosts...)
	h.p.Commit(map[string][]byte{filepath.Join(t.TempDir(), "x"): nil})
	if m := <-h.fatal; !strings.Contains(m, "in none of the stores") {
		t.Fatal(m)
	}
}

// A client reaches the blockmaster that leads through any peer, and its
// connection ends when that one is gone.
func TestThePeersPassConnectionsOnToTheLeader(t *testing.T) {
	t.Parallel()
	hosts := newHosts(t, 3)
	serve := map[*host]net.Listener{}
	front := map[*host]net.Listener{}
	for _, h := range hosts {
		l := waits.Listen(t)
		name := l.Addr().String()
		serve[h], front[h], h.cfg.Serve = l, waits.Listen(t), name
		go func() {
			for {
				c, err := l.Accept()
				if err != nil {
					return
				}
				go func() { // "<serve address> " and then an echo
					fmt.Fprintf(c, "%s ", name)
					_, _ = io.Copy(c, c)
				}()
			}
		}()
	}
	startAll(t, hosts...)
	forward := map[*host]*Forward{}
	for _, h := range hosts {
		forward[h] = h.p.Forward(front[h])
	}
	lead := leader(t, hosts...)
	forward[lead].Stop()
	if c, err := net.Dial("tcp", front[lead].Addr().String()); err == nil {
		c.Close()
		t.Fatal("the leader still has the address of blockmaster")
	}
	members(t, lead, hosts...)
	// reach returns an open connection to the leader through h.
	reach := func(h, lead *host) net.Conn {
		var c net.Conn
		eventually(t, "a connection to the leader", func() bool {
			var err error
			if c, err = net.Dial("tcp", front[h].Addr().String()); err != nil {
				return false
			}
			_ = c.SetDeadline(time.Now().Add(5 * time.Second))
			fmt.Fprint(c, "ping")
			b := make([]byte, len(lead.cfg.Serve)+5)
			if _, err := io.ReadFull(c, b); err != nil || string(b) != lead.cfg.Serve+" ping" {
				c.Close()
				return false
			}
			return true
		})
		return c
	}
	others := without(hosts, lead)
	ends := func(c net.Conn) {
		t.Helper()
		defer c.Close()
		if _, err := c.Read(make([]byte, 1)); err == nil || os.IsTimeout(err) {
			t.Fatalf("the connection is still there: %v", err)
		}
	}
	old := []net.Conn{reach(others[0], lead), reach(others[1], lead)}
	lead.kill() // its listener stays, as the connections of a host that lost its power do
	next := leader(t, others...)
	forward[next].Stop()
	for _, c := range old {
		ends(c)
	}
	last := without(others, next)[0]
	c := reach(last, next)
	forward[last].Stop()
	ends(c)
}

func TestPeersWithCertificates(t *testing.T) {
	t.Parallel()
	hosts := newHosts(t, 3)
	dir := t.TempDir()
	ca := authtest.NewCA(t, "ca")
	cert, key := ca.IssueNamed(t, "blockmaster", time.Now().Add(time.Hour), "blockmaster").WriteFiles(t, dir, "master")
	for _, h := range hosts {
		h.cfg.TLS = link.TLSFiles{Cert: cert, Key: key, CA: ca.WriteCA(t, dir)}
	}
	startAll(t, hosts...)
	lead := leader(t, hosts...)
	members(t, lead, hosts...)
	lead.change("authority", "v1.json", "one")
	lead.kill()
	lead = leader(t, without(hosts, lead)...)
	lead.wantFiles(map[string]string{"authority/v1.json": "one"})
	// A connection without a certificate gets no answer.
	n := &network{}
	if h, err := n.ask(lead.cfg.Self); err == nil {
		t.Fatalf("a plaintext connection is answered: %+v", h)
	}
}
