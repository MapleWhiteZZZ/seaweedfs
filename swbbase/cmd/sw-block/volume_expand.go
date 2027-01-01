package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

// runOpsVolumeExpand has the master make a volume larger while it is used, and
// waits until its hosts can see the size. While a replica is missing, the
// master says which, and is asked again.
func runOpsVolumeExpand(args []string, stdout, stderr io.Writer) int {
	const name = "sw-block ops volume expand"
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprintf(stderr, "usage: %s --master ADDR --size-bytes N [--timeout 60s] NAME\n", name)
	}
	master := fs.String("master", "", "master gRPC address")
	size := fs.Uint64("size-bytes", 0, "the size that the volume shall have (multiple of 4096)")
	timeout := fs.Duration("timeout", time.Minute, "how long to wait for the replicas")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *master == "" || *size == 0 || *size%4096 != 0 || *timeout <= 0 || fs.NArg() != 1 || fs.Arg(0) == "" {
		fs.Usage()
		return 2
	}
	conn, err := link.DialMasterFromEnv(*master)
	if err != nil {
		policy, detail := operatorAnswer(err, answer.Ops)
		fmt.Fprintf(stderr, "%s: connection configuration: %v\n", name, detail)
		return policy.Exit
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	again := time.NewTicker(time.Second)
	defer again.Stop()
	request := &control.ExpandVolumeRequest{VolumeId: fs.Arg(0), SizeBytes: *size}
	for {
		resp, err := control.NewLifecycleServiceClient(conn).ExpandVolume(ctx, request)
		if err == nil {
			if err := json.NewEncoder(stdout).Encode(struct {
				Status    string `json:"status"`
				Volume    string `json:"volume"`
				SizeBytes uint64 `json:"size_bytes"`
			}{"expanded", request.VolumeId, resp.GetSizeBytes()}); err != nil {
				fmt.Fprintf(stderr, "%s: %s has %d bytes, output failed: %v\n", name, request.VolumeId, resp.GetSizeBytes(), err)
				return 1
			}
			return 0
		}
		if status.Code(err) == codes.Unavailable {
			select {
			case <-ctx.Done():
			case <-again.C:
				continue
			}
		}
		policy, _ := operatorAnswer(err, answer.Ops)
		cure := policy.Cure
		if policy.Retryable {
			cure = "run the same command again, it goes on from there"
		}
		fmt.Fprintf(stderr, "%s: %v; %s\n", name, err, cure)
		return policy.Exit
	}
}
