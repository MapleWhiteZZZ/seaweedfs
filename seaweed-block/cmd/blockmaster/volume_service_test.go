package main

import (
	"context"
	"errors"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/host/master"
	"github.com/seaweedfs/seaweed-block/core/launcher"
)

// serviceWorld is a master and a Kubernetes API server in one.
type serviceWorld struct {
	primaries []master.PrimaryFrontend // of the volumes that exist
	deleted   []string                 // the ones whose deletion the master knows of
	addrs     map[string]string        // as the master would answer a status query
	services  map[string]string        // volume -> the endpoint of its Service
	fail      map[string]error         // volume -> the answer to its next calls
	calls     []string
}

func (w *serviceWorld) WriteThroughPrimaries() []master.PrimaryFrontend { return w.primaries }
func (w *serviceWorld) HasVolume(id string) bool {
	return slices.ContainsFunc(w.primaries, func(p master.PrimaryFrontend) bool { return p.VolumeID == id })
}
func (w *serviceWorld) LeaveUnknownVolume(id string) bool {
	return !w.HasVolume(id) && !slices.Contains(w.deleted, id)
}
func (w *serviceWorld) SetVolumeServiceAddr(id, addr string) { w.addrs[id] = addr }
func (w *serviceWorld) ApplyVolumeService(_ context.Context, _ string, to launcher.VolumeEndpoint) (string, error) {
	w.calls = append(w.calls, "apply "+to.VolumeID+" "+to.Addr)
	if err := w.fail[to.VolumeID]; err != nil {
		return "", err
	}
	w.services[to.VolumeID] = to.Addr
	return "service-of-" + to.VolumeID, nil
}
func (w *serviceWorld) ListVolumeServices(context.Context, string) ([]string, error) {
	w.calls = append(w.calls, "list")
	var out []string
	for id := range w.services {
		out = append(out, id)
	}
	return out, nil
}
func (w *serviceWorld) DeleteVolumeService(_ context.Context, _, id string) error {
	w.calls = append(w.calls, "delete "+id)
	delete(w.services, id)
	return nil
}

func TestTheAddressOfAVolumeFollowsItsPrimary(t *testing.T) {
	w := &serviceWorld{addrs: map[string]string{}, services: map[string]string{}, fail: map[string]error{}}
	s := newVolumeServices(w, "ns")
	s.connect = func() (volumeServiceClient, error) { return w, nil }
	now := time.Unix(1000, 0)
	// tick runs one tick and wants exactly these calls of it.
	tick := func(after time.Duration, wantErr bool, want ...string) {
		t.Helper()
		now = now.Add(after)
		w.calls = nil
		if err := s.tick(context.Background(), now); (err != nil) != wantErr {
			t.Fatalf("tick: %v, want an error: %v", err, wantErr)
		}
		if !slices.Equal(w.calls, want) {
			t.Fatalf("calls %q, want %q", w.calls, want)
		}
	}
	at := func(id, addr string) master.PrimaryFrontend {
		return master.PrimaryFrontend{VolumeID: id, ReplicaID: "r1", Protocol: "nvme", Addr: addr}
	}

	w.primaries = []master.PrimaryFrontend{at("a", "one:1"), at("b", "one:2")}
	tick(0, false, "apply a one:1", "apply b one:2", "list")
	if want := map[string]string{"a": "service-of-a", "b": "service-of-b"}; !reflect.DeepEqual(w.addrs, want) {
		t.Fatalf("the master has the addresses %v, want %v", w.addrs, want)
	}
	tick(time.Second, false) // nothing moved: nothing is asked

	w.primaries[0] = at("a", "two:1")
	tick(time.Second, false, "apply a two:1")

	// Kubernetes refuses one volume: the other still moves, and the refused
	// one is asked for again.
	w.fail["a"] = errors.New("status=422")
	w.primaries = []master.PrimaryFrontend{at("a", "three:1"), at("b", "three:2")}
	tick(time.Second, false, "apply a three:1", "apply b three:2")
	// It does not answer at all: the rest waits for the next tick.
	w.fail["a"] = &url.Error{Op: "Patch", URL: "x", Err: errors.New("refused")}
	w.primaries[1] = at("b", "four:2")
	tick(time.Second, true, "apply a three:1")
	delete(w.fail, "a")
	tick(time.Second, false, "apply a three:1", "apply b four:2")

	// The sweep: the Service of a volume that was deleted is deleted, and one
	// that somebody deleted is made again.
	w.primaries, w.deleted = w.primaries[1:], []string{"a"}
	delete(w.services, "b")
	tick(volumeServiceSweep, false, "list", "delete a")
	if w.addrs["a"] != "" {
		t.Fatalf("the master still has the address %q of the volume that is gone", w.addrs["a"])
	}
	tick(time.Second, false, "apply b four:2")

	// A blockmaster on an empty directory knows neither the volumes nor a
	// deletion. They may be mounted: every address stays as it is.
	w.primaries, w.deleted = nil, nil
	s = newVolumeServices(w, "ns")
	s.connect = func() (volumeServiceClient, error) { return w, nil }
	tick(0, false, "list")
	tick(volumeServiceSweep, false, "list")
	if want := map[string]string{"b": "four:2"}; !reflect.DeepEqual(w.services, want) {
		t.Fatalf("the Services are %v, want %v", w.services, want)
	}
}

func TestTheVolumeServiceFlagNeedsWhatItWorksWith(t *testing.T) {
	good := []string{"--authority-store", t.TempDir(), "--launcher-volume-service", "--launcher-kubernetes-apply", "--launcher-loop-interval=1s",
		"--lifecycle-product-loop-interval=1s", "--launcher-replication-ack=sync-quorum", "--launcher-external-nvme"}
	if f, err := parseFlags(good); err != nil || !f.launcherVolumeService {
		t.Fatalf("with everything it needs: %v", err)
	}
	for _, without := range good[3:] {
		args := slices.DeleteFunc(slices.Clone(good), func(a string) bool { return a == without })
		if _, err := parseFlags(args); err == nil || !strings.Contains(err.Error(), "--launcher-volume-service requires") {
			t.Errorf("without %s: %v, want a refusal", without, err)
		}
	}
}
