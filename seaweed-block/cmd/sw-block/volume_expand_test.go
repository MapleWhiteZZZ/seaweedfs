package main

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// expandingMaster refuses with its answers, one a call, and then expands.
type expandingMaster struct {
	control.UnimplementedLifecycleServiceServer
	answers []error
	asked   []uint64
}

func (m *expandingMaster) ExpandVolume(ctx context.Context, q *control.ExpandVolumeRequest) (*control.ExpandVolumeResponse, error) {
	if _, ok := ctx.Deadline(); !ok || q.GetVolumeId() != "v1" {
		return nil, status.Errorf(codes.InvalidArgument, "volume %q, deadline %v", q.GetVolumeId(), ok)
	}
	m.asked = append(m.asked, q.GetSizeBytes())
	if n := len(m.asked); n <= len(m.answers) {
		return nil, m.answers[n-1]
	}
	return &control.ExpandVolumeResponse{SizeBytes: q.GetSizeBytes()}, nil
}

func TestTheExpandCommandWaitsForTheReplicas(t *testing.T) {
	for _, key := range []string{"SW_BLOCK_TLS_CERT", "SW_BLOCK_TLS_KEY", "SW_BLOCK_TLS_CA"} {
		t.Setenv(key, "")
	}
	missing := status.Error(codes.Unavailable, "replica r3 has 1048576")
	for _, c := range []struct {
		name    string
		answers []error
		flags   []string
		exit    int
		calls   int
		out     string // on stdout, or on stderr after a failure
	}{
		{"every replica has the size", nil, nil, 0, 1, `{"status":"expanded","volume":"v1","size_bytes":8192}`},
		{"one has it a little later", []error{missing}, nil, 0, 2, `"size_bytes":8192`},
		{"one does not have it in time", []error{missing, missing, missing}, []string{"--timeout", "500ms"}, 3, 1, "replica r3 has 1048576; run the same command again"},
		{"one cannot", []error{status.Error(codes.FailedPrecondition, "r3: no room on its disk")}, nil, 1, 1, "r3: no room on its disk; resolve"},
		{"there is no such volume", []error{status.Error(codes.NotFound, "v1 not found")}, nil, 1, 1, "v1 not found"},
		{"half a block", nil, []string{"--size-bytes", "8000"}, 2, 0, "usage:"},
		{"no size", nil, []string{"--size-bytes", "0"}, 2, 0, "usage:"},
		{"two volumes", nil, []string{"v2"}, 2, 0, "usage:"},
	} {
		t.Run(c.name, func(t *testing.T) {
			m := &expandingMaster{answers: c.answers}
			l, srv := waits.Listen(t), grpc.NewServer()
			control.RegisterLifecycleServiceServer(srv, m)
			go func() { _ = srv.Serve(l) }()
			var out, errout bytes.Buffer
			args := append([]string{"ops", "volume", "expand", "--master", l.Addr().String(), "--size-bytes", "8192"}, c.flags...)
			exit := run(append(args, "v1"), &out, &errout)
			srv.Stop() // no call goes on: the master's fields can be read
			said := out.String()
			if c.exit != 0 {
				said = errout.String()
			}
			if exit != c.exit || !strings.Contains(said, c.out) || c.exit != 0 && out.Len() != 0 {
				t.Errorf("exit %d, stdout %q, stderr %q; want exit %d and %q", exit, &out, &errout, c.exit, c.out)
			}
			if want := slices.Repeat([]uint64{8192}, c.calls); !slices.Equal(m.asked, want) {
				t.Errorf("the master was asked for %v; want %v", m.asked, want)
			}
		})
	}
}
