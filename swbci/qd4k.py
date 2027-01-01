#!/usr/bin/env python3
"""qd4k.py <bin dir> [secs=8]: 4 KiB random writes, then reads, 32 in flight, over NVMe/TCP on three replicas (sync-quorum) on 127.0.0.1. Prints the requests per second. User space only."""
import os, random, struct, sys, time
T = os.path.expanduser('~/.cache/gotmp/swblock/tools'); sys.path.insert(0, T)
B = os.path.abspath(sys.argv[1]); opt = dict(a.split('=', 1) for a in sys.argv[2:])
src = open(T + '/ret1.py').read(); src = src[:src.index("open(D + '/spec.yaml'")]
sys.argv = [sys.argv[0], B, 'qd4k', '1', 'window=8s']; exec(src)
from nvt import Host
SIZE, QD, secs, ids = 16384, 32, float(opt.get('secs', 8)), (1, 2, 3)
real = spawn
def spawn(name, args): real(name, [str(SIZE) if a == '256' else a for a in args])
open(D + '/spec.yaml', 'w').write('nodes:\n' + ''.join('  - {server_id: s%d, data_addr: "%s", ctrl_addr: "%s"}\n' % (i, P(i, 0), P(i, 1)) for i in ids) +
    'volumes:\n  - id: v1\n    size_bytes: %d\n    replication_factor: 3\n    placements:\n' % (SIZE * 4096) + ''.join('      - {server_id: s%d, replica_id: r%d}\n' % (i, i) for i in ids))
def load(q, op, data):
    fly, done, t0, rnd = {}, 0, time.time(), random.Random(1)
    while True:
        more = time.time() - t0 < secs
        while more and len(fly) < QD:
            sqe = q.sqe(op, rnd.randrange(SIZE), 1)
            fly[q.submit(sqe, data, 0) if op == 1 else q.submit(sqe, None, 4096)] = 1
        if not fly: return done / (time.time() - t0)
        typ, _, _, _, plen = struct.unpack('<BBBBI', q.recv(8)); body = q.recv(plen - 8)
        if typ == 7: continue
        if typ != 5: sys.exit('unexpected PDU %#x' % typ)
        cid, st = struct.unpack_from('<HH', body, 12); fly.pop(cid); done += 1
        if (st >> 1) & 0x7ff: sys.exit('status %#x' % ((st >> 1) & 0x7ff))
try:
    master(); time.sleep(0.5)
    for i in ids: vol(i)
    if not wait(whole, 60): sys.exit('the volume does not start %s' % D)
    a = P(primary(), 3).split(':'); h = Host((a[0], int(a[1])), 'nqn.2026-01.io.example:v1', timeout=60); q = h.q[0]   # h holds the admin queue
    d = os.urandom(4096)
    for i in range(SIZE): q.write(i, d)   # every block is written once, so that reads read data
    q.flush()
    w = load(q, 1, d); q.flush(); r = load(q, 2, None)
    print('QD4K %s: write %.0f/s, read %.0f/s' % (os.path.basename(B), w, r), flush=True)
finally:
    for n in list(pr): kill(n)
