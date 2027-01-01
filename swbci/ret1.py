#!/usr/bin/env python3
"""ret1.py <bin dir> <case> <times> [window=2s] [hb=200ms] [impl=walstore]: does a replica that comes back take part again?
Three replicas (sync-quorum) of one volume on 127.0.0.1, no guest. Cases:
  back     a supporting replica is killed, stays away longer than the freshness window, and starts again
  master   blockmaster is killed and starts again while all replicas run
  primary  a supporting replica is away; the primary's process restarts meanwhile; then the replica starts again
  lost     a supporting replica is away; the primary fails for good; then the replica starts again: does one of the two take over? (then the old primary starts again)
Per round: for each replica that should take part, is its data port open, and does the primary list it (state). Prints one line per round and a sum."""
import collections, json, os, shutil, signal, socket, subprocess, sys, time, urllib.request
sys.path.insert(0, os.path.expanduser('~/.cache/gotmp/swblock/tools'))
os.environ.pop('INVOCATION_ID', None)  # set in a systemd unit; the test-only lock directory is refused with it
B, case, times = sys.argv[1], sys.argv[2], int(sys.argv[3])
kw = dict(a.split('=', 1) for a in sys.argv[4:])
W, HB = kw.get('window', '2s'), kw.get('hb', '200ms')
win = float(W[:-1])
D = os.path.expanduser('~/.cache/gotmp/swblock/runs/ret/%s-%d' % (case, os.getpid())); shutil.rmtree(D, ignore_errors=True); os.makedirs(D)
def free(b):  # other tests on this machine listen here too
    import socket
    for q in range(b, b + 40):
        with socket.socket() as k:
            k.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try: k.bind(('127.0.0.1', q))
            except OSError: return False
    return True
base = next(b for b in [21000 + ((os.getpid() + i) % 250) * 40 for i in range(250)] if free(b))
P = lambda i, k: '127.0.0.1:%d' % (base + i * 5 + k)
M = P(4, 0)
pr = {}
def spawn(name, args):
    pr[name] = subprocess.Popen(args, stdout=open('%s/%s.log' % (D, name), 'ab'), stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, cwd=D)
def kill(name):
    p = pr.pop(name); p.send_signal(signal.SIGKILL); p.wait()
def master():
    spawn('m', [B + '/blockmaster', '--authority-store', D + '/m', '--lifecycle-store', D + '/l', '--listen', M, '--cluster-spec', D + '/spec.yaml', '--expected-slots-per-volume', '3',
                '--lifecycle-product-loop-interval', '200ms', '--freshness-window', W, '--launcher-replication-ack', 'sync-quorum'])
    for _ in range(100):  # a volume process that finds no master at its start exits with 75, for its unit to restart it
        try: socket.create_connection(tuple([M.split(':')[0], int(M.split(':')[1])]), 1).close(); return
        except OSError: time.sleep(0.05)
def vol(i):
    n = 's%d' % i
    for x in ('store', 'locks'):
        os.makedirs('%s/%s/%s' % (D, n, x), exist_ok=True); os.chmod('%s/%s/%s' % (D, n, x), 0o700)
    spawn(n, [B + '/blockvolume', '--volume-lock-dir-test-only', '%s/%s/locks' % (D, n), '--master', M, '--server-id', n, '--volume-id', 'v1', '--replica-id', 'r%d' % i, '--data-addr', P(i, 0), '--ctrl-addr', P(i, 1),
              '--status-addr', P(i, 2), '--durable-root', '%s/%s/store' % (D, n), '--durable-impl', kw.get('impl', 'walstore'), '--durable-blocks', '256', '--durable-blocksize', '4096', '--heartbeat-interval', kw.get('hb%d' % i, HB), '--t1-readiness',
              '--replication-ack', 'sync-quorum', '--recovery-mode', 'dual-lane', '--nvme-listen', P(i, 3), '--nvme-subsysnqn', 'nqn.2026-01.io.example:v1'])
def get(i, path):
    try: return json.load(urllib.request.urlopen('http://%s%s' % (P(i, 2), path), timeout=2))
    except (OSError, ValueError): return None
def primary():
    best = (0, 0)
    for i in (1, 2, 3):
        s = get(i, '/status?volume=v1')
        if s and s.get('Healthy') and s.get('AuthorityRole') == 'primary': best = max(best, (s['Epoch'], i))
    return best[1]
def port(i):
    try: socket.create_connection(tuple([P(i, 0).split(':')[0], int(P(i, 0).split(':')[1])]), 1).close(); return True
    except OSError: return False
def peers(p):
    s = get(p, '/status/peers?volume=v1') or {}
    return {x['ReplicaID']: x['State'] for x in s.get('Peers') or []}
def wait(f, secs):
    end = time.time() + secs
    while time.time() < end:
        v = f()
        if v: return v
        time.sleep(0.1)
    return f()
def whole():
    p = primary()
    if not p: return None
    s = peers(p)
    return p if len(s) == 2 and all(v == 'healthy' for v in s.values()) and all(port(i) for i in (1, 2, 3) if i != p) else None
open(D + '/spec.yaml', 'w').write('nodes:\n' + ''.join('  - {server_id: s%d, data_addr: "%s", ctrl_addr: "%s"}\n' % (i, P(i, 0), P(i, 1)) for i in (1, 2, 3)) +
    'volumes:\n  - id: v1\n    size_bytes: 1048576\n    replication_factor: 3\n    placements:\n' + ''.join('      - {server_id: s%d, replica_id: r%d}\n' % (i, i) for i in (1, 2, 3)))
sums = collections.Counter()
try:
    master(); time.sleep(0.5)
    for i in (1, 2, 3): vol(i)
    if not wait(whole, 40): sys.exit('the volume does not start: primary %s peers %s' % (primary(), peers(primary() or 1)))
    for r in range(times):
        p = primary(); q = next(i for i in (3, 2, 1) if i != p)
        if case == 'back':
            kill('s%d' % q); time.sleep(win + 1); vol(q)
        elif case == 'master':
            seen = {i: open('%s/s%d.log' % (D, i)).read().count('assignment stream delivery') for i in (1, 2, 3)}
            kill('m'); time.sleep(float(kw.get('away', 1))); master()
            wait(lambda: all(open('%s/s%d.log' % (D, i)).read().count('assignment stream delivery') > seen[i] for i in seen), 30); time.sleep(1)
        elif case == 'primary':
            kill('s%d' % q); time.sleep(win + 1); e0 = (get(p, '/status?volume=v1') or {}).get('Epoch'); kill('s%d' % p); vol(p); t = time.time(); n = wait(primary, float(kw.get('patience', 25)))
            if n:   # it must also take a write and a flush
                from nvt import Host, Err
                t2 = time.time() - t; ep = (get(n, '/status?volume=v1') or {}).get('Epoch'); a = P(n, 3).split(':'); w = None
                while w is None and time.time() - t < 60:
                    try: h = Host((a[0], int(a[1])), 'nqn.2026-01.io.example:v1'); h.q[0].write(r, bytes([r + 1]) * 4096); h.q[0].flush(); w = time.time() - t; h.close()
                    except Err: time.sleep(0.2)
                print('   while r%d is away: r%d serves %.1f s after r%d was started again (epoch %s, before %s); a write and a flush are answered after %s' % (q, n, t2, p, ep, e0, '%.1f s' % w if w else 'more than 60 s'), flush=True)
            else: print('   while r%d is away: NO PRIMARY %.0f s after r%d was started again' % (q, time.time() - t, p), flush=True)
            sums['served meanwhile' if n else 'did not serve meanwhile'] += 1
            time.sleep(1); vol(q)
        elif case == 'lost':
            kill('s%d' % q); time.sleep(win + 1); kill('s%d' % p); time.sleep(win + 2); vol(q); t = time.time(); n = wait(primary, float(kw.get('patience', 25)))
            print('   r%d is gone and r%d is back: %s' % (p, q, 'r%d serves after %.1f s' % (n, time.time() - t) if n else 'NO PRIMARY in %.0f s' % (time.time() - t)), flush=True)
            sums['taken over' if n else 'not taken over'] += 1
            vol(p)
        t = time.time(); ok = wait(whole, 25); p = primary()
        ev = (get(p, '/status?volume=v1') or {}).get('EndpointVersion') if p else None
        print('round %d: %s after %.1f s; primary r%s ev %s peers %s ports %s' % (r + 1, 'whole' if ok else 'NOT WHOLE', time.time() - t, p, ev, peers(p) if p else None, [port(i) for i in (1, 2, 3)]), flush=True)
        sums['whole' if ok else 'not whole'] += 1
        if not ok:  # what brings it back: a restart of the replicas that stayed out
            for i in (1, 2, 3):
                if i != p and not port(i): kill('s%d' % i); vol(i)
            t = time.time(); ok = wait(whole, 25)
            print('   a second restart of what stayed out: %s after %.1f s; peers %s' % ('whole' if ok else 'still not', time.time() - t, peers(primary()) if primary() else None), flush=True)
            sums['second restart ' + ('helps' if ok else 'does not')] += 1
            if not ok: break
finally:
    for n in list(pr): kill(n)
print(case, 'window', W, dict(sums), D)
