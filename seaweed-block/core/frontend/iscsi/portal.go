package iscsi

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"slices"
	"sync"
	"time"
)

// Login statuses that only a portal gives (RFC 7143 11.13.5).
const (
	LoginStatusRedirect uint8 = 0x01

	LoginDetailMovedTemporarily uint8 = 0x01 // of LoginStatusRedirect
	LoginDetailSessionType      uint8 = 0x09 // of LoginStatusInitiatorErr: not supported
	LoginDetailUnavailable      uint8 = 0x01 // of LoginStatusTargetErr
)

const (
	portalLogins       = 256 // at a time
	portalLoginTimeout = 10 * time.Second
	portalDialTimeout  = time.Second
	portalAcceptPause  = time.Second
)

// Portal is one address for every volume, whichever replica is its primary. It
// serves no volume itself: it answers a login with the address at which the
// volume takes logins now, and the initiator logs in there. An initiator keeps
// the address that it was given first and goes back to it when that session
// ends, so it is sent to the primary of that time.
//
// A portal asks nobody for a secret, as discovery does not. The target that it
// names does.
type Portal struct {
	// Locate returns the address at which the target of this name takes logins,
	// "" while nobody serves it. known is false for a name that no volume has.
	Locate func(target string) (addr string, known bool)
}

// Serve answers logins until ln is closed, and returns after the last answer.
func (p *Portal) Serve(ln net.Listener) {
	var logins sync.WaitGroup
	defer logins.Wait()
	// Each login has a place until it is answered. If there is none for another
	// one, the oldest connection whose login has not been read gives its place up:
	// it sends nothing, or the initiator comes again. If all have been read, the
	// other one waits for an answer: the look-up of a primary can wait for a slow
	// disk, and a closed connection would not end that.
	places := make(chan struct{}, portalLogins)
	silent := &silentConns{}
	for {
		conn, err := ln.Accept()
		if errors.Is(err, net.ErrClosed) {
			return
		}
		if err != nil {
			// Out of file descriptors, for one. Nobody would start it again.
			log.Printf("iscsi: portal: accept: %v", err)
			<-time.After(portalAcceptPause)
			continue
		}
		if len(places) == portalLogins {
			silent.closeOldest()
		}
		places <- struct{}{}
		silent.add(conn)
		logins.Go(func() {
			defer func() { <-places }()
			defer conn.Close()
			if err := p.login(conn, silent); err != nil && !errors.Is(err, io.EOF) {
				log.Printf("iscsi: portal: login from %s: %v", conn.RemoteAddr(), err)
			}
		})
	}
}

// silentConns are the connections whose login has not been read, oldest first.
type silentConns struct {
	mu    sync.Mutex
	conns []net.Conn
}

func (s *silentConns) add(conn net.Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.conns = append(s.conns, conn)
}

// remove reports whether conn was still there: closeOldest has not closed it.
func (s *silentConns) remove(conn net.Conn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	i := slices.Index(s.conns, conn)
	if i >= 0 {
		s.conns = slices.Delete(s.conns, i, i+1)
	}
	return i >= 0
}

func (s *silentConns) closeOldest() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.conns) > 0 {
		_ = s.conns[0].Close()
		s.conns = slices.Delete(s.conns, 0, 1)
	}
}

func (p *Portal) login(conn net.Conn, silent *silentConns) error {
	err := conn.SetDeadline(time.Now().Add(portalLoginTimeout))
	var req *PDU
	if err == nil {
		req, err = readLogin(conn)
	}
	if !silent.remove(conn) {
		return fmt.Errorf("closed for a later one: %d were open", portalLogins)
	}
	if err != nil {
		return err
	}
	resp, note := p.answer(req)
	if note != "" {
		log.Printf("iscsi: portal: login from %s: %s", conn.RemoteAddr(), note)
	}
	return WritePDU(conn, resp)
}

func readLogin(conn net.Conn) (*PDU, error) {
	req := &PDU{}
	if _, err := io.ReadFull(conn, req.BHS[:]); err != nil {
		return nil, err
	}
	// No longer segment is allowed during login (RFC 7143 13.12).
	if n := req.DataSegmentLength(); req.Opcode() != OpLoginReq || n > rfcMaxRecvDataSegmentLength {
		return nil, fmt.Errorf("%w: %s with %d bytes", ErrLoginInvalidRequest, OpcodeName(req.Opcode()), n)
	}
	return ReadPDU(io.MultiReader(bytes.NewReader(req.BHS[:]), conn))
}

// answer returns the response to a login request, and what to log about it.
func (p *Portal) answer(req *PDU) (resp *PDU, note string) {
	resp = &PDU{}
	resp.SetOpcode(OpLoginResp)
	resp.SetISID(req.ISID())
	resp.SetInitiatorTaskTag(req.InitiatorTaskTag())
	params, err := ParseParams(req.DataSegment)
	if err != nil {
		setLoginReject(resp, LoginStatusInitiatorErr, LoginDetailInitiatorError)
		return resp, err.Error()
	}
	if session, _ := params.Get("SessionType"); session == SessionTypeDiscovery {
		setLoginReject(resp, LoginStatusInitiatorErr, LoginDetailSessionType)
		return resp, "discovery is not served here"
	}
	target, ok := params.Get("TargetName")
	if !ok {
		setLoginReject(resp, LoginStatusInitiatorErr, LoginDetailMissingParam)
		return resp, "no TargetName"
	}
	addr, known := p.Locate(target)
	if !known {
		setLoginReject(resp, LoginStatusInitiatorErr, LoginDetailNotFound)
		return resp, fmt.Sprintf("no volume has the name %q", target)
	}
	if addr == "" || !takesConnections(addr) {
		// The initiator comes again. A failover takes a while, so not logged.
		setLoginReject(resp, LoginStatusTargetErr, LoginDetailUnavailable)
		return resp, ""
	}
	resp.SetLoginStatus(LoginStatusRedirect, LoginDetailMovedTemporarily)
	answer := NewParams()
	answer.Set("TargetAddress", addr)
	resp.DataSegment = answer.Encode()
	return resp, fmt.Sprintf("%s is at %s", target, addr)
}

// takesConnections is asked before an address is given out: an initiator that
// is sent to a host without power tries to connect there for minutes, and does
// not ask the portal again in that time.
func takesConnections(addr string) bool {
	conn, err := net.DialTimeout("tcp", addr, portalDialTimeout)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}
