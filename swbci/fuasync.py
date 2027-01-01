#!/usr/bin/env python3
"""fuasync.py (tools/fua.py with the number of log syncs of each process) <bin dir> <seconds> [qd=1,8,32] [mode=fua|plain|flush]: three healthy replicas (sync-quorum) and a guest that keeps qd 4 KiB writes in flight, each with FUA (fua), without (plain), or each followed by its own flush (flush, qd 1 only).
Prints for each qd: writes per second, median and p99 latency."""
import os, random, shutil, struct, sys, threading, time
sys.path.insert(0, os.path.expanduser('~/.cache/gotmp/swblock/tools'))
B, secs = os.path.abspath(sys.argv[1]), float(sys.argv[2]); kw = dict(a.split('=', 1) for a in sys.argv[3:])
qds, mode = [int(x) for x in kw.get('qd', '1,8,32').split(',')], kw.get('mode', 'fua')
src = open(os.path.expanduser('~/.cache/gotmp/swblock/tools/ret1.py')).read(); src = src[:src.index("open(D + '/spec.yaml'")]
sys.argv = [sys.argv[0], B, 'fua', '1', 'window=30s']; exec(src)
from nvt import Host, Err, Gone
SIZE = 65536
open(D + '/spec.yaml', 'w').write('nodes:\n' + ''.join('  - {server_id: s%d, data_addr: "%s", ctrl_addr: "%s"}\n' % (i, P(i, 0), P(i, 1)) for i in (1, 2, 3)) +
    'volumes:\n  - id: v1\n    size_bytes: %d\n    replication_factor: 3\n    placements:\n' % (SIZE * 4096) + ''.join('      - {server_id: s%d, replica_id: r%d}\n' % (i, i) for i in (1, 2, 3)))
import subprocess
real = spawn
extra = kw.get('args', '').split()
def spawn(name, args): real(name, [str(SIZE) if a == '256' else a for a in args] + (extra if name.startswith('s') else []))
def reap_one(q):   # the next completion: (cid, status)
    while 1:
        h = q.recv(8); typ, flags, hlen, pdo, plen = struct.unpack('<BBBBI', h); body = q.recv(plen - 8)
        if typ == 5: return struct.unpack_from('<IIHHHH', body, 0)[4:6]
        raise Gone('PDU type %#x' % typ)
try:
    master(); time.sleep(0.5)
    for i in (1, 2, 3): vol(i)
    if not wait(whole, 60): sys.exit('the volume does not start')
    p = primary(); time.sleep(2); a = P(p, 3).split(':'); h = Host((a[0], int(a[1])), 'nqn.2026-01.io.example:v1'); q = h.q[0]; r = random.Random(1)
    def syncs(i):   # physical syncs of the log of one process
        for x in (get(i, '/status/durable?volume=v1') or {}).get('Volumes') or []: return x['WriteProfile']['DurabilityLatency']['WAL']['FileSync']['Count']
    for qd in qds:
        before = {i: syncs(i) for i in (1, 2, 3)}
        at, lat, errs, n = {}, [], 0, 0; pay = os.urandom(4096); t0 = time.time(); end = t0 + secs
        def one():
            at[q.submit(q.sqe(1, r.randrange(SIZE), 1, fua=mode == 'fua'), pay)] = time.time()
        if mode == 'flush':
            while time.time() < end: t1 = time.time(); q.write(r.randrange(SIZE), pay); q.flush(); lat.append(time.time() - t1); n += 1
        else:
            for _ in range(qd): one()
            while at:
                cid, st = reap_one(q); lat.append(time.time() - at.pop(cid)); n += 1; errs += bool(st >> 1 & 0x7ff)
                if time.time() < end: one()
        t = time.time() - t0; lat.sort()
        per = {i: (syncs(i) - before[i]) / n for i in (1, 2, 3)}
        print('%s %s qd=%d: %.0f writes/s, median %.1f ms, p99 %.1f ms, errors %d; log syncs per write: primary %.2f, replicas %s; load %s' % (os.path.basename(B), mode, qd, n / t, 1000 * lat[len(lat) // 2], 1000 * lat[len(lat) * 99 // 100], errs, per[p], ' and '.join('%.2f' % per[i] for i in (1, 2, 3) if i != p), open('/proc/loadavg').read().split()[0]), flush=True)
finally:
    for n in list(pr): kill(n)
    shutil.rmtree(D, ignore_errors=True)
