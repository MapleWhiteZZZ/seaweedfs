package peers

import (
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/hashicorp/raft"
)

// A connection between peers starts with one byte: what it is for.
const (
	forRaft  = 'r'
	forHello = 'h'
)

const handshakeTimeout = 5 * time.Second

// hello is a peer's answer to a forHello connection.
type hello struct {
	ID string `json:"id"`
	// HasState: it has, or had, a part in a group: a first peer that lost its
	// disk must not form a second one.
	HasState bool `json:"has_state"`
}

// network is the listener between the peers. Its Accept and Dial are raft's.
type network struct {
	net.Listener
	tls  *tls.Config // nil: plaintext, on loopback only
	raft chan net.Conn
	me   func() hello
	done chan struct{}
	once sync.Once
}

func newNetwork(l net.Listener, t *tls.Config, me func() hello) *network {
	n := &network{Listener: l, tls: t, raft: make(chan net.Conn), me: me, done: make(chan struct{})}
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				select {
				case <-n.done:
					return
				case <-time.After(50 * time.Millisecond): // out of descriptors, say
					continue
				}
			}
			go n.welcome(c)
		}
	}()
	return n
}

func (n *network) welcome(c net.Conn) {
	_ = c.SetDeadline(time.Now().Add(handshakeTimeout))
	if n.tls != nil {
		c = tls.Server(c, n.tls)
	}
	var what [1]byte
	if _, err := io.ReadFull(c, what[:]); err != nil {
		_ = c.Close()
		return
	}
	switch what[0] {
	case forRaft:
		_ = c.SetDeadline(time.Time{})
		select {
		case n.raft <- c:
			return
		case <-n.done:
		}
	case forHello:
		_ = json.NewEncoder(c).Encode(n.me())
	}
	_ = c.Close()
}

func (n *network) Accept() (net.Conn, error) {
	select {
	case c := <-n.raft:
		return c, nil
	case <-n.done:
		return nil, net.ErrClosed
	}
}

func (n *network) Close() error {
	n.once.Do(func() { close(n.done) })
	return n.Listener.Close()
}

func (n *network) Dial(addr raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	return n.dial(string(addr), forRaft, timeout)
}

func (n *network) dial(addr string, what byte, timeout time.Duration) (net.Conn, error) {
	var c net.Conn
	var err error
	d := &net.Dialer{Timeout: timeout}
	if n.tls == nil {
		c, err = d.Dial("tcp", addr)
	} else {
		c, err = tls.DialWithDialer(d, "tcp", addr, n.tls)
	}
	if err != nil {
		return nil, err
	}
	_ = c.SetWriteDeadline(time.Now().Add(timeout))
	if _, err := c.Write([]byte{what}); err != nil {
		_ = c.Close()
		return nil, err
	}
	_ = c.SetWriteDeadline(time.Time{})
	return c, nil
}

func (n *network) ask(addr string) (hello, error) {
	c, err := n.dial(addr, forHello, time.Second)
	if err != nil {
		return hello{}, err
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(2 * time.Second))
	var h hello
	if err := json.NewDecoder(io.LimitReader(c, 4096)).Decode(&h); err != nil {
		return hello{}, err
	}
	if h.ID == "" {
		return hello{}, fmt.Errorf("peer %s says no id", addr)
	}
	return h, nil
}
