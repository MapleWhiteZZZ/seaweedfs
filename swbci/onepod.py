#!/usr/bin/env python3
"""onepod.py <bin dir> [vols=2] [window=4s] [hb=1s] [patience=30]: one volume's primary process is gone for good, while its server still reports (other volumes' processes run there).
<vols> volumes, three replicas each (sync-quorum), on the same three servers, every replica its own process, as in Kubernetes. The primary process of v1 is killed: does v1 get another primary, after how long, and is
all that was flushed there? Then (if it did not) the server's other processes are killed too: does it now?"""
import json, os, shutil, signal, socket, subprocess, sys, time, urllib.request
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
os.environ.pop('INVOCATION_ID', None)
from nvt import Host, Err
B = os.path.abspath(sys.argv[1]); kw = dict(a.split('=', 1) for a in sys.argv[2:])
V, W, HB, PAT = int(kw.get('vols', 2)), kw.get('window', '4s'), kw.get('hb', '1s'), float(kw.get('patience', 30))
D = os.path.expanduser('~/.cache/gotmp/swblock/runs/ret/onepod-%d' % os.getpid()); shutil.rmtree(D, ignore_errors=True); os.makedirs(D)
def free(b, n):
    for q in range(b, b + n):
        with socket.socket() as k:
            k.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try: k.bind(('127.0.0.1', q))
            except OSError: return False
    return True
N = 1 + V * 15
base = next(b for b in [15000 + ((os.getpid() + i) % 60) * 100 for i in range(60)] if free(b, N))
A = lambda v, i, k: '127.0.0.1:%d' % (base + 1 + (v - 1) * 15 + (i - 1) * 5 + k)
M = '127.0.0.1:%d' % base
pr = {}
def spawn(name, args): pr[name] = subprocess.Popen(args, stdout=open('%s/%s.log' % (D, name), 'ab'), stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, cwd=D)
def kill(name): p = pr.pop(name); p.send_signal(signal.SIGKILL); p.wait()
def vol(v, i):
    n = 'v%ds%d' % (v, i)
    for x in ('store', 'locks'): os.makedirs('%s/%s/%s' % (D, n, x), exist_ok=True); os.chmod('%s/%s/%s' % (D, n, x), 0o700)
    spawn(n, [B + '/blockvolume', '--volume-lock-dir-test-only', '%s/%s/locks' % (D, n), '--master', M, '--server-id', 's%d' % i, '--volume-id', 'v%d' % v, '--replica-id', 'r%d' % i, '--data-addr', A(v, i, 0), '--ctrl-addr', A(v, i, 1),
              '--status-addr', A(v, i, 2), '--durable-root', '%s/%s/store' % (D, n), '--durable-impl', 'walstore', '--durable-blocks', '256', '--durable-blocksize', '4096', '--heartbeat-interval', HB, '--t1-readiness',
              '--replication-ack', 'sync-quorum', '--recovery-mode', 'dual-lane', '--nvme-listen', A(v, i, 3), '--nvme-subsysnqn', 'nqn.2026-01.io.example:v%d' % v])
def get(v, i, path):
    try: return json.load(urllib.request.urlopen('http://%s%s?volume=v%d' % (A(v, i, 2), path, v), timeout=2))
    except (OSError, ValueError): return None
def primary(v):
    best = (0, 0)
    for i in (1, 2, 3):
        s = get(v, i, '/status')
        if s and s.get('Healthy') and s.get('AuthorityRole') == 'primary': best = max(best, (s['Epoch'], i))
    return best[::-1] if best[1] else None
def whole(v):
    p = primary(v)
    if not p: return None
    s = {x['ReplicaID']: x['State'] for x in (get(v, p[0], '/status/peers') or {}).get('Peers') or []}
    return p if len(s) == 2 and all(x == 'healthy' for x in s.values()) else None
def wait(f, secs):
    end = time.time() + secs
    while time.time() < end:
        r = f()
        if r: return r
        time.sleep(0.1)
    return f()
def host(v, i): a = A(v, i, 3).split(':'); return Host((a[0], int(a[1])), 'nqn.2026-01.io.example:v%d' % v)
open(D + '/spec.yaml', 'w').write('nodes:\n' + ''.join('  - {server_id: s%d, data_addr: "%s", ctrl_addr: "%s"}\n' % (i, A(1, i, 0), A(1, i, 1)) for i in (1, 2, 3)) + 'volumes:\n' +
    ''.join('  - id: v%d\n    size_bytes: 1048576\n    replication_factor: 3\n    placements:\n' % v + ''.join('      - {server_id: s%d, replica_id: r%d}\n' % (i, i) for i in (1, 2, 3)) for v in range(1, V + 1)))
try:
    spawn('m', [B + '/blockmaster', '--authority-store', D + '/m', '--lifecycle-store', D + '/l', '--listen', M, '--cluster-spec', D + '/spec.yaml', '--expected-slots-per-volume', '3',
                '--lifecycle-product-loop-interval', '200ms', '--freshness-window', W, '--launcher-replication-ack', 'sync-quorum'])
    if not wait(lambda: not free(base, 1), 10): sys.exit('blockmaster does not listen')
    time.sleep(0.3)
    for v in range(1, V + 1):
        for i in (1, 2, 3): vol(v, i)
    for v in range(1, V + 1):
        if not wait(lambda: whole(v), 40): sys.exit('v%d does not start %s' % (v, D))
    p = primary(1); h = host(1, p[0])
    for k in range(40): h.q[0].write(k, bytes([k + 1]) * 4096)
    h.q[0].flush()
    kill('v1s%d' % p[0]); t = time.time()
    print('v1: its primary process r%d@%d is gone; %d more process(es) of server s%d still report' % (*p, V - 1, p[0]), flush=True)
    n = wait(lambda: primary(1), PAT); took = time.time() - t
    if not n and V > 1:
        print('v1: NO PRIMARY in %.0f s' % took, flush=True)
        for v in range(2, V + 1): kill('v%ds%d' % (v, p[0]))
        t = time.time(); n = wait(lambda: primary(1), PAT)
        print('now the whole server is silent: v1 has %s after %.1f s' % ('r%d@%d' % n if n else 'NO PRIMARY', time.time() - t), flush=True)
    elif n:
        h = host(1, n[0]); bad = [k for k in range(40) if h.q[0].read(k, 1) != bytes([k + 1]) * 4096]
        print('v1: r%d@%d serves after %.1f s, wrong blocks %s; the other volumes: %s' % (*n, took, bad, {v: primary(v) for v in range(2, V + 1)}), flush=True)
    print('RESULT %s: %s' % (os.path.basename(B), 'taken over' if n and took < PAT else 'not taken over while the server reports'), D)
finally:
    for x in list(pr): kill(x)
