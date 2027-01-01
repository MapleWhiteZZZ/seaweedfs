#!/usr/bin/env python3
"""live.py <bin dir> [master=1 | replicas=1 | rebuild=1] [listen=1]: what /metrics of real processes says. User space only.
Three replicas (sync-quorum) of one volume on 127.0.0.1 and a guest over NVMe/TCP. Prints the answers to a scrape with and without the volume named, the series of the I/O counters after a known number of commands, and how long a scrape takes while the guest writes.
replicas=1: also what the primary says while a replica is away, when it is back, and while both are away. master=1: also the metrics of blockmaster, before and after a failover. rebuild=1: what the primary says while a replica that lost its disk is rebuilt (a volume of 512 MiB). listen=1: each process also gets --metrics-listen; what that listener answers."""
import os, shutil, sys, time, struct, threading, urllib.request, urllib.error
T = os.path.expanduser('~/.cache/gotmp/swblock/tools'); sys.path.insert(0, T)
B = os.path.abspath(sys.argv[1]); opt = dict(a.split('=', 1) for a in sys.argv[2:])
src = open(T + '/ret1.py').read(); src = src[:src.index("open(D + '/spec.yaml'")]
sys.argv = [sys.argv[0], B, 'live', '1', 'window=8s']; exec(src)
from nvt import Host, Err, Gone
SIZE = 131072 if opt.get('rebuild') == '1' else 16384
ids = (1, 2, 3)
real = spawn
def spawn(name, args):
    if name == 'm' and opt.get('master') == '1': args = args + ['--status-listen', P(4, 1)]
    if opt.get('listen') == '1': args = args + ['--metrics-listen', P(4, 2) if name == 'm' else P(int(name[1:]), 4)]
    real(name, [str(SIZE) if a == '256' else a for a in args])
open(D + '/spec.yaml', 'w').write('nodes:\n' + ''.join('  - {server_id: s%d, data_addr: "%s", ctrl_addr: "%s"}\n' % (i, P(i, 0), P(i, 1)) for i in ids) +
    'volumes:\n  - id: v1\n    size_bytes: %d\n    replication_factor: 3\n    placements:\n' % (SIZE * 4096) + ''.join('      - {server_id: s%d, replica_id: r%d}\n' % (i, i) for i in ids))
def scrape(addr, path='/metrics'):
    t = time.time()
    try: r = urllib.request.urlopen('http://%s%s' % (addr, path), timeout=5); code, text = r.status, r.read().decode()
    except urllib.error.HTTPError as e: code, text = e.code, e.read().decode()
    return code, text, time.time() - t
def series(text): return {l.rsplit(' ', 1)[0]: float(l.rsplit(' ', 1)[1]) for l in text.split('\n') if l and l[0] != '#'}
raw = [0]  # each answer is also kept as a file, for lint/
def show(title, addr, *words):
    code, text, took = scrape(addr); s = series(text) if code == 200 else {}
    print('-- %s (%d, %d series, %d bytes, %.1f ms)' % (title, code, len(s), len(text), took * 1e3))
    raw[0] += 1; open('%s/runs/agents/metrics/raw/%s-%s-%02d.prom' % (os.path.dirname(T), os.path.basename(B), next((k for k in ('master', 'replicas', 'rebuild') if opt.get(k)), 'io'), raw[0]), 'w').write(text)
    for k, v in s.items():
        if any(w in k for w in words) and '_bucket' not in k: print('   %s %s' % (k, ('%.6f' % v).rstrip('0').rstrip('.')))
    return s
def guest(p): a = P(p, 3).split(':'); return Host((a[0], int(a[1])), 'nqn.2026-01.io.example:v1', timeout=30)
try:
    master(); time.sleep(0.5)
    for i in ids: vol(i)
    if not wait(whole, 60): sys.exit('the volume does not start %s' % D)
    p = primary(); others = [i for i in ids if i != p]; A = P(p, 2)
    for path in ('/metrics', '/metrics?volume=v1', '/metrics?volume=other'):
        code, text, took = scrape(A, path); print('GET %s: %d, %d lines, first: %s' % (path, code, len(text.strip().split('\n')), text.split('\n')[0][:100]))
    if opt.get('listen') == '1':
        for who, addr in [('blockmaster', P(4, 2))] + [('blockvolume of r%d' % i, P(i, 4)) for i in ids]:
            print('-- metrics listener of %s: %s' % (who, ', '.join('GET %s: %d' % (x, scrape(addr, x)[0]) for x in ('/metrics', '/status?volume=v1', '/status/workspace-lease', '/'))))
    h = guest(p); q = h.q[0]; d = os.urandom(4096)
    for i in range(10): q.write(i, d)
    for i in range(3): q.write(20 + i, d, fua=True)
    for i in range(2): q.flush()
    for i in range(5): q.read(i, 2)
    show('after 10 writes of 4 KiB, 3 with FUA, 2 flushes, 5 reads of 8 KiB', A, 'swblock_io_', 'swblock_volume', 'swblock_replica', 'swblock_disk', 'swblock_wal_used', 'swblock_wal_size')
    stop, n = threading.Event(), [0]
    def load():
        k = 0   # the one guest of this run: nothing else uses its queue until the thread has ended
        while not stop.is_set(): q.write(k % SIZE, d); q.flush() if k % 8 == 7 else None; k += 1
        n[0] = k
    th = threading.Thread(target=load); th.start(); took = []
    for _ in range(100): took.append(scrape(A)[2]); time.sleep(0.02)
    stop.set(); th.join(); took.sort()
    show('at the end of the load', A, 'swblock_wal_used', 'swblock_wal_size', 'swblock_disk')
    print('-- 100 scrapes while a guest writes (%d writes meanwhile): median %.2f ms, longest %.2f ms' % (n[0], took[50] * 1e3, took[-1] * 1e3))
    W = ('swblock_volume', 'swblock_replica', 'class="retryable"', 'in_progress')
    if opt.get('replicas') == '1':
        for i in others: show('replica r%d' % i, P(i, 2), 'swblock_volume', 'swblock_replica')
        x, y = others; kill('s%d' % x); time.sleep(0.3)
        for i in range(8): q.write(100 + i, d)
        q.flush(); show('r%d is away, 8 writes later' % x, A, *W)
        vol(x); wait(whole, 60); q.write(200, d); q.flush(); time.sleep(0.5); show('it is back', A, *W)
        kill('s%d' % x); kill('s%d' % y); time.sleep(0.3)
        st = []
        for i in range(3):
            try: q.write(300 + i, d); st.append('write ok')
            except Err as e: st.append('write %#x' % e.status)
            try: q.flush(); st.append('flush ok')
            except Err as e: st.append('flush %#x' % e.status)
        print('   the guest got: %s' % ', '.join(st)); show('both are away', A, *W)
    elif opt.get('rebuild') == '1':
        x = others[0]; kill('s%d' % x); shutil.rmtree('%s/s%d/store' % (D, x)); time.sleep(0.3); vol(x); t0 = time.time(); seen = []
        while time.time() - t0 < 120:
            code, text, _ = scrape(A); s = series(text); r = 'volume="v1",replica="r%d"' % x
            now = [s.get('swblock_replica_rebuild_%s_bytes{%s}' % (k, r)) for k in ('sent', 'size')] + [st for st in ('healthy', 'degraded', 'catching_up', 'needs_rebuild') if s.get('swblock_replica_state{%s,state="%s"}' % (r, st)) == 1]
            if not seen or now != seen[-1][1]: seen.append((time.time() - t0, now))
            if now[0] and len([1 for _, n in seen if n[0]]) == 5: open('%s/runs/agents/metrics/raw/%s-rebuild-mid.prom' % (os.path.dirname(T), os.path.basename(B)), 'w').write(text)
            if now[2:] == ['healthy'] and time.time() - t0 > 1: break
            time.sleep(0.02)
        print('-- r%d starts with an empty disk; what the primary says of it (seconds, bytes sent, bytes in all, state):' % x)
        for t, n in seen: print('   %6.2f %s' % (t, n))
        show('it is back', A, 'swblock_volume_replicas', 'swblock_replica')
    elif opt.get('master') == '1':
        show('blockmaster', P(4, 1), 'swblock_master')
        code, text, took = scrape(P(4, 1)); print(text)
        kill('s%d' % p); t0 = time.time(); q = None
        while time.time() - t0 < 60:
            q = primary()
            if q and q != p: break
            time.sleep(0.2)
        time.sleep(1); show('r%d was killed, r%d is the primary after %.1f s' % (p, q, time.time() - t0), P(4, 1), 'swblock_master')
        vol(p); wait(whole, 60); time.sleep(1); show('r%d is back' % p, P(4, 1), 'swblock_master')
finally:
    for n in list(pr): kill(n)
    print(D)
