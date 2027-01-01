#!/usr/bin/env python3
"""ioq.py <bin dir> [proto=iscsi,nvme] [secs=4] [mib=64] [what=write,read,commit,mixed] [qd=1,8,32] [args='...'] [prof=0]: what one volume (three replicas, sync-quorum) gives one session at several queue depths. User space only.
write, read: qd random 4 KiB commands in flight. commit: qd independent streams, each writes 4 KiB and then syncs, and only then goes on, as the log of a database does.
journal: the same with what an fsync costs that also changes the size of the file: write, sync, write, sync. jfua: write, sync, write with FUA. mixed: 4 such streams beside one reader with qd reads in flight.
cold: random 16 KiB reads, as InnoDB reads its pages, after the page cache has let go of the store of the primary; the line ends with its read calls and bytes per read. seq: the same from the first block on, 32 KiB each.
rate=<n> (commit, NVMe only): the streams begin n commits per second between them, at set times; the latency counts from the time a commit was due. For a fair look at p99 when one side is faster.
Prints per line: operations per second, median and p99 latency. prof=1: a CPU profile of the primary per line, in runs/ut/ioq-<proto>-<what>-<qd>.prof.txt"""
import os, random, select, shutil, struct, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
B = os.path.abspath(sys.argv[1]); kw1 = dict(a.split('=', 1) for a in sys.argv[2:]); secs, mib = float(kw1.get('secs', 4)), int(kw1.get('mib', 64)); N = mib * 256
src = open(os.path.dirname(os.path.abspath(__file__)) + '/ret1.py').read(); src = src[:src.index("open(D + '/spec.yaml'")]
sys.argv = [sys.argv[0], B, 'ioq', '1', 'window=30s']; exec(src)
from nvt import Host, Gone
import isct
IQN = 'iqn.2026-01.io.example:v1'; ids = (1, 2, 3)
open(D + '/spec.yaml', 'w').write('nodes:\n' + ''.join('  - {server_id: s%d, data_addr: "%s", ctrl_addr: "%s"}\n' % (i, P(i, 0), P(i, 1)) for i in ids) +
    'volumes:\n  - id: v1\n    size_bytes: %d\n    replication_factor: 3\n    placements:\n' % (N * 4096) + ''.join('      - {server_id: s%d, replica_id: r%d}\n' % (i, i) for i in ids))
real = spawn
def spawn(name, args): real(name, [str(N) if a == '256' else a for a in args] + (['--iscsi-listen', P(int(name[1:]), 4), '--iscsi-iqn', IQN] + kw1.get('args', '').split() if name[0] == 's' else []))
class Nv:
    def __init__(s, p): a = P(p, 3).split(':'); s.h = Host((a[0], int(a[1])), 'nqn.2026-01.io.example:v1'); s.q = s.h.q[0]
    def write(s, b, d, fua=False): return s.q.submit(s.q.sqe(1, b, len(d) // 4096, fua=fua), d)
    def read(s, b, n): return s.q.submit(s.q.sqe(2, b, n), None, n * 4096)
    def sync(s): return s.q.submit(s.q.sqe(0))
    def one(s):
        while 1:
            typ, _, hlen, pdo, plen = struct.unpack('<BBBBI', s.q.recv(8)); b = s.q.recv(plen - 8)
            if typ == 5: cid, st = struct.unpack_from('<HH', b, 12); return cid, st >> 1 & 0x7ff
            if typ == 7:
                if b[-1:] and _ & 8: return struct.unpack_from('<H', b, 0)[0], 0   # data with the success flag: no completion follows
                continue
            raise Gone('PDU type %#x' % typ)
class Is:
    def __init__(s, p): a = P(p, 4).split(':'); s.s = isct.Session((a[0], int(a[1])), IQN); s.k = 4096 // s.s.bs
    def write(s, b, d, fua=False): return s.s.write(b * s.k, d, fua)
    def read(s, b, n): return s.s.read(b * s.k, n * s.k)
    def sync(s): return s.s.sync()
    def one(s): return s.s.one()[:2]
pay = os.urandom(4096)
def drop(p):
    """the page cache lets go of the clean pages of the store of replica p"""
    for d, _, fs in os.walk('%s/s%d' % (D, p)):
        for f in fs:
            if os.path.getsize(d + '/' + f) > 1 << 20:
                fd = os.open(d + '/' + f, os.O_RDONLY); os.fsync(fd); os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED); os.close(fd)
def rio(p): return dict((k, int(v)) for k, v in (l.split(': ') for l in open('/proc/%d/io' % pr['s%d' % p].pid).read().splitlines()))
def cold(c, p, what, qd):
    k = 4 if what == 'cold' else 8; drop(p); a = rio(p); rnd, at, lat, errs, pos = random.Random(time.time()), {}, [], 0, 0; t0 = time.time(); end = t0 + secs
    def go():
        nonlocal pos
        b = rnd.randrange(N // k) * k if what == 'cold' else pos % (N // k * k); pos += k; at[c.read(b, k)] = time.time()
    for _ in range(qd): go()
    while at:
        t, st = c.one(); now = time.time(); lat.append(now - at.pop(t)); errs += bool(st)
        if now < end: go()
    dt = time.time() - t0; z = rio(p); n = len(lat); lat.sort()
    return 'reads %6.0f/s of %d KiB, median %6.2f ms, p99 %6.2f ms; the primary: %.1f read calls and %.1f KiB from the disk for each%s' % (n / dt, 4 * k, 1000 * lat[n // 2], 1000 * lat[n * 99 // 100], (z['syscr'] - a['syscr']) / n, (z['read_bytes'] - a['read_bytes']) / n / 1024, ', errors %d' % errs if errs else '')
def run(c, what, qd):
    rnd, at, lat, errs = random.Random(1), {}, {'op': [], 'read': []}, 0; t0 = time.time(); end = t0 + secs
    seq = {'commit': 'ws', 'mixed': 'ws', 'journal': 'wsws', 'jfua': 'wswf'}.get(what)  # the steps of one commit
    streams = 0 if not seq else 4 if what == 'mixed' else qd; readers = qd if what in ('read', 'mixed') else 0; writers = qd if what == 'write' else 0
    def go(kind, begun=None):  # kind: read, write, or the step of a stream
        t = c.read(rnd.randrange(N), 1) if kind == 'read' else c.sync() if kind != 'write' and seq[kind] == 's' else c.write(rnd.randrange(N), pay, kind != 'write' and seq[kind] == 'f'); at[t] = (kind, begun or time.time())
    for _ in range(streams): go(0)
    for _ in range(readers): go('read')
    for _ in range(writers): go('write')
    rate = float(kw1.get('rate', 0)); due = []   # the streams that wait for their next turn
    while at or due:
        while due and due[0] <= time.time(): go(0, due.pop(0))
        if due and not c.q.buf and not select.select([c.q.s], [], [], max(0, due[0] - time.time()))[0]: continue
        if not at: continue
        t, st = c.one(); kind, b = at.pop(t); now = time.time(); errs += bool(st); step = kind if isinstance(kind, int) else None
        if step is not None and step + 1 < len(seq): go(step + 1, b); continue
        lat['read' if kind == 'read' else 'op'].append(now - b)
        if rate and step is not None:
            if b + streams / rate < end: due.append(b + streams / rate); due.sort()
        elif now < end: go(kind if step is None else 0)
    dt = time.time() - t0; o = []
    for k, l in lat.items():
        if l: l.sort(); o.append('%s %6.0f/s, median %6.2f ms, p99 %6.2f ms' % ({'op': 'commits' if streams else 'writes', 'read': 'reads'}[k], len(l) / dt, 1000 * l[len(l) // 2], 1000 * l[len(l) * 99 // 100]))
    return '; '.join(o) + (', errors %d' % errs if errs else '')
prof = kw1.get('prof') == '1'
if prof: os.makedirs(D + '/prof', exist_ok=True); os.environ['SWBLOCK_CPU_PROFILE_DIR'] = D + '/prof'
try:
    master(); time.sleep(0.5)
    for i in ids: vol(i)
    if not wait(whole, 60): sys.exit('the volume does not start %s' % D)
    p = primary(); c = Nv(p); t, fly = time.time(), 0          # every block is written once
    for b in range(N):
        c.write(b, pay); fly += 1
        if fly >= 48: c.one(); fly -= 1
    while fly: c.one(); fly -= 1
    c.sync(); c.one(); print('%s filled %d MiB in %.1f s' % (os.path.basename(B), mib, time.time() - t), flush=True); c.h.close()
    time.sleep(2)
    for proto in kw1.get('proto', 'iscsi,nvme').split(','):
        c = {'nvme': Nv, 'iscsi': Is}[proto](p)
        for what in kw1.get('what', 'write,read,commit,mixed').split(','):
            for qd in [int(x) for x in kw1.get('qd', '1,8,32').split(',')]:
                if prof: os.kill(pr['s%d' % p].pid, 10); time.sleep(0.2)
                r = cold(c, p, what, qd) if what in ('cold', 'seq') else run(c, what, qd); print('%-9s %-5s %-6s qd %2d: %s' % (os.path.basename(B), proto, what, qd, r), flush=True)
                if prof: os.kill(pr['s%d' % p].pid, 10); time.sleep(0.5)
    if prof: print('profiles', D + '/prof', os.listdir(D + '/prof'))
finally:
    for n in list(pr): kill(n)
    if not prof: shutil.rmtree(D, ignore_errors=True)
