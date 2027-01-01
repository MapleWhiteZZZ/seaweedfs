#!/bin/bash
# gatelog.sh <version> <seconds>: an idle cluster of 3 volumes with three replicas each, real processes. How fast blockmaster's log grows, and how far its timeline goes back.
set -u
mkdir -p seaweed-block/zz_probe
cat > seaweed-block/zz_probe/main.go <<'G'
package main

import (
	"context"
	"fmt"
	"os"
	"time"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	conn, err := grpc.NewClient(os.Args[1], grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		panic(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := control.NewClusterEvidenceServiceClient(conn).GetClusterStatus(ctx, &control.GetClusterStatusRequest{})
	if err != nil {
		panic(err)
	}
	var oldest time.Time
	count := map[string]int{}
	for _, e := range resp.GetEvents() {
		count[e.GetEventType()]++
		if t := e.GetEventTime().AsTime(); oldest.IsZero() || t.Before(oldest) {
			oldest = t
		}
	}
	fmt.Printf("events=%d oldest_age_s=%.1f status=%s volumes=%d types=%v\n", len(resp.GetEvents()), time.Since(oldest).Seconds(), resp.GetStatus(), len(resp.GetVolumes()), count)
}
G
(cd seaweed-block && go build -o /tmp/probe ./zz_probe) || exit 1
cat > /tmp/run.py <<'P'
import json, os, shutil, signal, socket, subprocess, sys, time, urllib.request
B, secs = os.path.abspath(sys.argv[1]), int(sys.argv[2])
D = '/tmp/cluster'; os.makedirs(D)
P = lambda i, k: '127.0.0.1:%d' % (21000 + i * 5 + k)
M = '127.0.0.1:20500'
pr = []
def spawn(name, args): pr.append(subprocess.Popen(args, stdout=open('%s/%s.log' % (D, name), 'ab'), stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, cwd=D))
nodes = range(1, 10)
vol = lambda i: ('v%d' % ((i - 1) // 3 + 1), (i - 1) % 3 + 1)
spec = 'nodes:\n' + ''.join('  - {server_id: s%d, data_addr: "%s", ctrl_addr: "%s"}\n' % (i, P(i, 0), P(i, 1)) for i in nodes) + 'volumes:\n'
for v in range(3):
    spec += '  - id: v%d\n    size_bytes: 1048576\n    replication_factor: 3\n    placements:\n' % (v + 1) + ''.join('      - {server_id: s%d, replica_id: r%d}\n' % (v * 3 + r, r) for r in (1, 2, 3))
open(D + '/spec.yaml', 'w').write(spec)
def status(i):
    try: return json.load(urllib.request.urlopen('http://%s/status?volume=%s' % (P(i, 2), vol(i)[0]), timeout=2))
    except (OSError, ValueError): return None
def peers(i):
    try: return [x['State'] for x in json.load(urllib.request.urlopen('http://%s/status/peers?volume=%s' % (P(i, 2), vol(i)[0]), timeout=2)).get('Peers') or []]
    except (OSError, ValueError): return []
def healthy():
    n = 0
    for i in nodes:
        s = status(i)
        if s and s.get('Healthy') and s.get('AuthorityRole') == 'primary' and peers(i) == ['healthy', 'healthy']: n += 1
    return n
try:
    spawn('m', [B + '/blockmaster', '--authority-store', D + '/m', '--lifecycle-store', D + '/l', '--listen', M, '--cluster-spec', D + '/spec.yaml', '--expected-slots-per-volume', '3',
                '--lifecycle-product-loop-interval', '100ms', '--launcher-replication-ack', 'sync-quorum'])
    for _ in range(100):
        try: socket.create_connection(('127.0.0.1', 20500), 1).close(); break
        except OSError: time.sleep(0.1)
    for i in nodes:
        n = 's%d' % i
        for x in ('store', 'locks'):
            os.makedirs('%s/%s/%s' % (D, n, x)); os.chmod('%s/%s/%s' % (D, n, x), 0o700)
        spawn(n, [B + '/blockvolume', '--volume-lock-dir-test-only', '%s/%s/locks' % (D, n), '--master', M, '--server-id', n, '--volume-id', vol(i)[0], '--replica-id', 'r%d' % vol(i)[1],
                  '--data-addr', P(i, 0), '--ctrl-addr', P(i, 1), '--status-addr', P(i, 2), '--durable-root', '%s/%s/store' % (D, n), '--durable-impl', 'walstore', '--durable-blocks', '256',
                  '--durable-blocksize', '4096', '--t1-readiness', '--replication-ack', 'sync-quorum', '--recovery-mode', 'dual-lane'])
    end = time.time() + 90
    while healthy() < 3:
        if time.time() > end:
            print(open(D + '/m.log', errors='replace').read()[-3000:]); sys.exit('only %d volumes are healthy' % healthy())
        time.sleep(0.5)
    time.sleep(10)
    size, t = os.path.getsize(D + '/m.log'), time.time()
    time.sleep(secs)
    grown, took = os.path.getsize(D + '/m.log') - size, time.time() - t
    with open(D + '/m.log', 'rb') as f:
        f.seek(size); tail = f.read()
    print('log: %d bytes and %d lines in %.0f s = %.3f MB an hour' % (grown, tail.count(b'\n'), took, grown / took * 3600 / 1e6))
    for l in tail.decode(errors='replace').splitlines()[:6]: print('   ' + l[:300])
    sys.stdout.flush()
    subprocess.run(['/tmp/probe', M], check=True)
    print('healthy volumes at the end: %d; running %.0f s' % (healthy(), time.time() - t))
finally:
    for p in pr: p.send_signal(signal.SIGKILL)
P
echo "== $1"; nproc; python3 -I /tmp/run.py "$PWD/bin-$1" "$2"
