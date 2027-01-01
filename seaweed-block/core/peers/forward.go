package peers

import (
	"encoding/json"
	"io"
	"net"
	"sync"
	"time"

	"github.com/hashicorp/raft"
)

func encode(e entry) ([]byte, error) { return json.Marshal(e) }

// Forward passes the connections of l on to the blockmaster that leads, as
// they are (its TLS too), until Stop. Without a leader it closes them, and the
// client tries again.
type Forward struct {
	l     net.Listener
	mu    sync.Mutex
	conns map[net.Conn]struct{} // nil when stopped
	to    string
	stop  chan struct{}
	done  sync.WaitGroup
}

// Forward starts on l.
func (p *Peer) Forward(l net.Listener) *Forward {
	f := &Forward{l: l, conns: map[net.Conn]struct{}{}, stop: make(chan struct{})}
	f.done.Add(2)
	go func() {
		defer f.done.Done()
		for {
			c, err := l.Accept()
			if err != nil {
				select {
				case <-f.stop:
					return
				case <-time.After(50 * time.Millisecond):
					continue
				}
			}
			go f.pass(c)
		}
	}()
	// What goes to a leader that is gone ends with it, and not when its
	// connections time out.
	go func() {
		defer f.done.Done()
		for {
			f.lead(p.leader())
			select {
			case <-f.stop:
				return
			case <-time.After(p.cfg.tick / 4):
			}
		}
	}()
	return f
}

// leader is where the blockmaster that leads listens, "" when nobody leads or
// this peer does, and is not ready.
func (p *Peer) leader() string {
	if addr, _ := p.raft.LeaderWithID(); addr == "" || p.raft.State() == raft.Leader {
		return ""
	}
	p.machine.mu.Lock()
	defer p.machine.mu.Unlock()
	return p.machine.state.Serve
}

func (f *Forward) lead(to string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if to == f.to {
		return
	}
	f.to = to
	for c := range f.conns {
		_ = c.Close()
	}
}

// keep holds on to c, to close it when the leader changes. It says no when
// that has happened by now.
func (f *Forward) keep(c net.Conn, to string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.conns == nil || to == "" || to != f.to {
		return false
	}
	f.conns[c] = struct{}{}
	return true
}

func (f *Forward) drop(c net.Conn) {
	f.mu.Lock()
	delete(f.conns, c)
	f.mu.Unlock()
	_ = c.Close()
}

func (f *Forward) pass(in net.Conn) {
	defer f.drop(in)
	f.mu.Lock()
	to := f.to
	f.mu.Unlock()
	if !f.keep(in, to) {
		return
	}
	out, err := net.DialTimeout("tcp", to, 2*time.Second)
	if err != nil {
		return
	}
	defer f.drop(out)
	if !f.keep(out, to) {
		return
	}
	go func() {
		_, _ = io.Copy(out, in)
		_ = out.Close()
		_ = in.Close()
	}()
	_, _ = io.Copy(in, out)
}

// Stop frees the address.
func (f *Forward) Stop() {
	close(f.stop)
	_ = f.l.Close()
	f.mu.Lock()
	for c := range f.conns {
		_ = c.Close()
	}
	f.conns = nil
	f.mu.Unlock()
	f.done.Wait()
}
