#!/usr/bin/env python3
"""reload.py <bin dir> [kill=p|r|rr] [away=0|never] [mib=64] [size=<mib>] [qd=8] [secs=2] [retry=0.003] [window=8s] [args='...']: processes of a volume are killed while a guest writes, and start again. User space only.
Three replicas (sync-quorum), a volume of <size> MiB whose first <mib> MiB are written and used. A guest keeps <qd> writes of random 4 KiB blocks in flight on one NVMe/TCP association, with a flush now and then. After <secs> the process of the primary (p), of one replica (r) or of both
replicas (rr) gets a SIGKILL and starts again <away> s later. away=never (with kill=p): it does not come back; the times then count from the moment the next primary serves. A write that is refused is repeated after <retry> s; when the connection is gone the guest connects again and repeats what was in flight.
Prints, from the start of the new process: the time to the first write that is acknowledged and to all replicas healthy; the longest wait of a write; how far the log of the primary grew before the first acknowledgement;
what the primary decided per replica. Then every block is read back: it holds the last flushed write of the guest or a later one. One volume per run (a third start of a process within 10 minutes counts as a crash loop)."""
import json, os, random, re, select, shutil, struct, subprocess, sys, threading, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
B = os.path.abspath(sys.argv[1]); kw0 = dict(a.split('=', 1) for a in sys.argv[2:])
never = kw0.get('away') == 'never'
what, away, mib, qd, secs, retry = kw0.get('kill', 'p'), 0.0 if never else float(kw0.get('away', 0)), int(kw0.get('mib', 64)), int(kw0.get('qd', 8)), float(kw0.get('secs', 2)), float(kw0.get('retry', 0.003))
N = mib * 256; V = int(kw0.get('size', mib)) * 256   # blocks in use, blocks of the volume
src = open(os.path.dirname(os.path.abspath(__file__)) + '/ret1.py').read(); src = src[:src.index("open(D + '/spec.yaml'")]
assert src.count("'--durable-blocks', '256'") == 1
src = src.replace("'--durable-blocks', '256'", "'--durable-blocks', str(V)")
sys.argv = [sys.argv[0], B, 'reload', '1', 'window=%s' % kw0.get('window', '8s')]; exec(src)
from nvt import Host, Err, Gone
more = kw0.get('args', '').split(); real = spawn
def spawn(name, args): real(name, args + (more if name[0] == 's' else []))
ids = (1, 2, 3)
def role():
    best = (0, 0)
    for i in ids:
        s = get(i, '/status?volume=v1')
        if s and s.get('Healthy') and s.get('AuthorityRole') == 'primary': best = max(best, (s['Epoch'], i))
    return best
def ok():
    e, p = role()
    if not p: return None
    s = peers(p); return p if len(s) == 2 and all(v == 'healthy' for v in s.values()) else None
def host(i): return Host((P(i, 3).split(':')[0], int(P(i, 3).split(':')[1])), 'nqn.2026-01.io.example:v1', timeout=30)
open(D + '/spec.yaml', 'w').write('nodes:\n' + ''.join('  - {server_id: s%d, data_addr: "%s", ctrl_addr: "%s"}\n' % (i, P(i, 0), P(i, 1)) for i in ids) +
    'volumes:\n  - id: v1\n    size_bytes: %d\n    replication_factor: 3\n    placements:\n' % (V * 4096) + ''.join('      - {server_id: s%d, replica_id: r%d}\n' % (i, i) for i in ids))
blk = lambda lba, gen: (b'%08d.%08d|' % (lba, gen) * 230)[:4096]
genof = lambda d: (int(d[:8]), int(d[9:17])) if d[8:9] == b'.' else (-1, -1)
sent, flushed = [0] * N, [0] * N          # per block: the newest generation given to the volume, and the newest one flushed
acks, waits_, errs = [], [], {}
now_p, stop = [0], threading.Event()
def guest():
    """One association with qd writes in flight and a flush now and then, as a Linux guest has it."""
    rnd, gen, h = random.Random(1), 0, None
    slots = []                              # [lba, gen, begun, not before, cid or None]
    loose, flush = [], None                 # acknowledged and not flushed; the flush in flight: [what it covers, cid or None, not before]
    busy = set()
    while True:
        now = time.time()
        if not stop.is_set():
            while len(slots) < qd:
                lba = rnd.randrange(N)
                if lba in busy: continue
                gen += 1; busy.add(lba); sent[lba] = gen; slots.append([lba, gen, now, 0, None])
        elif not slots and not flush: return
        elif now > stop.at + 30: return
        if flush is None and len(loose) >= 8 * qd // 4: flush, loose = [loose, None, 0], []
        try:
            if h is None:
                for x in slots: x[4] = None
                if flush: flush[1] = None
                h = host(now_p[0])
            q = h.q[0]
            for x in slots:
                if x[4] is None and x[3] <= now: x[4] = q.submit(q.sqe(1, x[0], 1), blk(x[0], x[1]))
            if flush and flush[1] is None and flush[2] <= now: flush[1] = q.submit(q.sqe(0))
            if len(q.buf) < 8 and not select.select([q.s], [], [], 0.002)[0]: continue
            typ, _, _, _, plen = struct.unpack('<BBBBI', q.recv(8)); body = q.recv(plen - 8)
            if typ != 5: raise Gone('PDU type %#x' % typ)
            cid, st = struct.unpack_from('<HH', body, 12); st >>= 1; now = time.time()
            x = next((x for x in slots if x[4] == cid), None)
            if st & 0x7ff:
                errs[st & 0x7ff] = errs.get(st & 0x7ff, 0) + 1
                if x: x[3], x[4] = now + retry, None
                elif flush and flush[1] == cid: flush[1], flush[2] = None, now + retry
                if st & 0x7ff in (0x302, 0x303): h.admin.close(); q.close(); h = None; time.sleep(0.01)
            elif x: acks.append(now); waits_.append((now - x[2], x[2])); loose.append((x[0], x[1])); busy.discard(x[0]); slots.remove(x)
            elif flush and flush[1] == cid:
                for b, g in flush[0]: flushed[b] = max(flushed[b], g)
                flush = None
        except Err as x: errs[x.status] = errs.get(x.status, 0) + 1; h = None; time.sleep(retry)   # a refused connect
        except Gone: h = None; time.sleep(0.01)
try:
    master(); time.sleep(0.5)
    for i in ids: vol(i)
    if not wait(ok, 60): sys.exit('the volume does not start %s %s' % (role(), D))
    e0, p = role(); now_p[0] = p; h = host(p)
    q, fly, tf = h.q[0], {}, time.time()
    for b in list(range(0, N, 8)) + [None] * 32:       # 32 writes of 32 KiB in flight
        while fly and (len(fly) >= 32 or b is None):
            typ, _, _, _, plen = struct.unpack('<BBBBI', q.recv(8)); body = q.recv(plen - 8)
            if typ == 9:
                cid, ttag, off, ln = struct.unpack_from('<HHII', body, 0); q.send(struct.pack('<BBBBIHHIII', 6, 4, 24, 24, 24 + ln, cid, ttag, off, ln, 0) + fly[cid][off:off + ln]); continue
            cid, st = struct.unpack_from('<HH', body, 12); fly.pop(cid)
            if (st >> 1) & 0x7ff: sys.exit('fill: status %#x %s' % ((st >> 1) & 0x7ff, D))
        if b is not None: d = b''.join(blk(x, 0) for x in range(b, b + 8)); fly[q.submit(q.sqe(1, b, 8), d)] = d
    q.flush(); tf = time.time() - tf
    if not wait(ok, 20): sys.exit('not healthy after the fill %s' % D)
    time.sleep(1)
    th = threading.Thread(target=guest, daemon=True); th.start()
    time.sleep(secs)
    down = [p] if what == 'p' else [i for i in ids if i != p][:len(what)]
    size = {i: os.path.getsize('%s/s%d.log' % (D, i)) for i in ids}; before = len(acks); rate = before / secs
    for i in down: pr['s%d' % i].send_signal(9)
    tk = time.time()
    for i in down: kill('s%d' % i)
    time.sleep(away)
    if never:
        nxt = wait(lambda: (lambda r: r[1] if r[1] and r[1] not in down and r[0] > e0 else None)(role()), 90)
        if not nxt: sys.exit('no next primary %s' % D)
        now_p[0] = nxt; rest = [i for i in ids if i not in down and i != nxt][0]
        print('   r%d is primary %.1f s after the kill' % (nxt, time.time() - tk), flush=True)
        def ok():
            s = peers(nxt); return nxt if any(k.startswith('r%d' % rest) and v == 'healthy' for k, v in s.items()) else None
    t0 = time.time()
    for i in [] if never else down: vol(i)
    since = tk + 0.5 if never else t0 + 0.02
    first = wait(lambda: next((a for a in acks[before:] if a > since), None), 60)
    q = None; end = time.time() + 90
    while time.time() < end and not q:
        q = ok(); time.sleep(0.05)
    t1 = time.time(); time.sleep(0.5); stop.at = time.time(); stop.set(); th.join(40)
    e1, p1 = role()
    log = open('%s/s%d.log' % (D, p1), errors='replace').read()[size[p1] if p1 not in down else 0:] if p1 else ''
    if p1 in down: log = open('%s/s%d.log' % (D, p1), errors='replace').read()[size[p1]:]
    lsn = [int(x) for x in re.findall(r'success R=\d+ S=\d+ H=(\d+)', log)]
    rec = re.search(r'recover\w*[^\n]*?LSN=(\d+)', log)
    print('%s kill=%s away=%g mib=%d of %d qd=%d (filled in %.1f s, %d writes/s before): first acknowledged write after %s s, all healthy after %.2f s%s, the longest wait of a write %.2f s; errors %s; primary r%d@%d (was r%d@%d)' % (os.path.basename(B), what, away, mib, V // 256, qd, tf, rate,
        '%.2f' % (first - t0) if first else '-', t1 - t0, (' (%.2f and %.2f s after the kill)' % ((first or t1) - tk, t1 - tk) if never else '') + ('' if q else ' (NOT healthy)'), max(w for w, _ in waits_), {hex(a): b for a, b in sorted(errs.items())}, p1, e1, p, e0), flush=True)
    for l in re.findall(r'[^\n]*(?:recovered LSN|adopted as PRIMARY|seed rejected|success R=|sends \d+ of|peer r\d state)[^\n]*', log)[:int(kw0.get('lines', 14))]: print('   ' + l[:200])
    if not q:   # what it did instead: the kinds of lines with how often, and the last lines of the primary and of a replica that was away
        kinds = {}
        for l in log.splitlines(): k = re.sub(r'[0-9a-f]*\d[0-9a-f]*', '#', l[27:])[:110]; kinds[k] = kinds.get(k, 0) + 1
        for k, c in sorted(kinds.items(), key=lambda x: -x[1])[:25]: print('   %6d %s' % (c, k))
        for i in [p1] + [x for x in down if x != p1][:1]: print('   -- r%s' % i + ''.join('\n   ' + l[:330] for l in open('%s/s%s.log' % (D, i), errors='replace').read().splitlines()[-25:]))
    if q:
        h = host(p1); bad = []
        for b in range(0, N, 8):
            d = h.q[0].read(b, 8)
            for x in range(8):
                l, g = genof(d[x * 4096:x * 4096 + 17])
                if l != b + x or not flushed[b + x] <= g <= sent[b + x]: bad.append((b + x, l, g, flushed[b + x], sent[b + x]))
        print('   read back: %d blocks, %d wrong %s' % (N, len(bad), bad[:4]))
finally:
    stop.set()
    for n in list(pr): kill(n)
    print('   ' + D)
