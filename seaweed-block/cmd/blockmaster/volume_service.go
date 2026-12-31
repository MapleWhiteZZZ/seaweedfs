package main

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"time"

	"github.com/seaweedfs/seaweed-block/core/host/master"
	"github.com/seaweedfs/seaweed-block/core/launcher"
)

// volumeServiceSweep is how often the Services in Kubernetes are compared
// with the volumes: one whose volume was deleted is deleted, one that is
// missing is made again.
const volumeServiceSweep = time.Minute

type volumeServiceHost interface {
	WriteThroughPrimaries() []master.PrimaryFrontend
	HasVolume(volumeID string) bool
	LeaveUnknownVolume(volumeID string) bool
	SetVolumeServiceAddr(volumeID, addr string)
}

type volumeServiceClient interface {
	ApplyVolumeService(ctx context.Context, namespace string, to launcher.VolumeEndpoint) (string, error)
	ListVolumeServices(ctx context.Context, namespace string) ([]string, error)
	DeleteVolumeService(ctx context.Context, namespace, volumeID string) error
}

// volumeServices keeps the address of each write-through volume on its
// primary (--launcher-volume-service).
type volumeServices struct {
	h         volumeServiceHost
	connect   func() (volumeServiceClient, error)
	namespace string
	leadsTo   map[string]string // volume -> the frontend that its address leads to
	refused   map[string]string // volume -> the last error, which is logged once
	swept     time.Time
}

func newVolumeServices(h volumeServiceHost, namespace string) *volumeServices {
	return &volumeServices{h: h, namespace: namespace, leadsTo: map[string]string{}, refused: map[string]string{},
		connect: func() (volumeServiceClient, error) { return launcher.NewInClusterDeploymentClient() }}
}

func (s *volumeServices) run(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ; ; <-ticker.C {
		if err := s.tick(context.Background(), time.Now()); err != nil {
			fmt.Fprintln(os.Stderr, "blockmaster: volume services:", err)
		}
	}
}

// tick calls Kubernetes only when a volume has a new primary, and for the
// sweep.
func (s *volumeServices) tick(ctx context.Context, now time.Time) error {
	var moved []master.PrimaryFrontend
	for _, p := range s.h.WriteThroughPrimaries() {
		if s.leadsTo[p.VolumeID] != p.Addr {
			moved = append(moved, p)
		}
	}
	sweep := now.Sub(s.swept) >= volumeServiceSweep
	if len(moved) == 0 && !sweep {
		return nil
	}
	client, err := s.connect()
	if err != nil {
		return err
	}
	for _, p := range moved {
		addr, err := client.ApplyVolumeService(ctx, s.namespace, launcher.VolumeEndpoint{VolumeID: p.VolumeID, Protocol: p.Protocol, Addr: p.Addr})
		if unanswered := (*url.Error)(nil); errors.As(err, &unanswered) {
			return err // nor would it answer for the next volume
		}
		if err != nil {
			if s.refused[p.VolumeID] != err.Error() {
				fmt.Fprintf(os.Stderr, "blockmaster: volume %s has no address of its own (logged once until it changes): %v\n", p.VolumeID, err)
			}
			s.refused[p.VolumeID] = err.Error()
			continue
		}
		delete(s.refused, p.VolumeID)
		s.leadsTo[p.VolumeID] = p.Addr
		s.h.SetVolumeServiceAddr(p.VolumeID, addr)
		fmt.Fprintf(os.Stderr, "blockmaster: volume %s: its address %s leads to primary %s at %s\n", p.VolumeID, addr, p.ReplicaID, p.Addr)
	}
	if !sweep {
		return nil
	}
	if err := s.sweep(ctx, client); err != nil {
		return err
	}
	s.swept = now
	return nil
}

func (s *volumeServices) sweep(ctx context.Context, client volumeServiceClient) error {
	volumes, err := client.ListVolumeServices(ctx, s.namespace)
	if err != nil {
		return err
	}
	there := map[string]bool{}
	for _, id := range volumes {
		// A new Service would have another address: a host that has the volume
		// mounted does not find it.
		if s.h.HasVolume(id) || s.h.LeaveUnknownVolume(id) {
			there[id] = true
			continue
		}
		if err := client.DeleteVolumeService(ctx, s.namespace, id); err != nil {
			return err
		}
		s.h.SetVolumeServiceAddr(id, "")
		delete(s.leadsTo, id)
		fmt.Fprintf(os.Stderr, "blockmaster: volume %s is gone, and its address too\n", id)
	}
	for id := range s.leadsTo {
		if !there[id] {
			delete(s.leadsTo, id)
		}
	}
	return nil
}
