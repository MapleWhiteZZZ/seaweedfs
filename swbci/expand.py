#!/usr/bin/env python3
"""expand.py <bin dir> [events=none,r,p,m,back,backp] [mib=32] [step=16] [qd=4] [window=8s]: a volume gets larger while a guest writes, and something fails meanwhile. User space only.
Three replicas (sync-quorum), started with --durable-blocks for the first size and never with another, as a launcher does it. The guest keeps <qd> writes of random 4 KiB blocks in flight over one NVMe/TCP association, with
flushes, and finds the primary again by itself. One round per event: `sw-block ops volume expand` asks for <step> MiB more; from its success on the guest writes to the new blocks too. Meanwhile, or around it:
  none   nothing
  r, p   the process of one supporting replica, or of the primary, gets a SIGKILL up to 0.4 s after the request began, and starts again 0.3 s later
  m      blockmaster does (its cluster spec has the first size)
  back   one replica is away before the request, comes back after 3 s of writes to the new blocks, and takes part again
  backp  as back, and the primary is killed as soon as that replica starts: the one that comes back must not be the primary with its small store; the old primary starts again 12 s later
Every 50 ms the guest's host asks for the size of the namespace: it never gets smaller. When the command has succeeded every replica that runs tells a host the new size, and one that comes back with a small store
tells it with its first answer (a host with a path to each takes the size of its disk from any of them). At the end each replica in turn is made the primary (the others are killed and come back) and every block is read back:
the last flushed write of the guest or a later one, zeros where nothing was written. Prints one line per round and RESULT."""
import json, os, random, select, struct, subprocess, sys, threading, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
B = os.path.abspath(sys.argv[1]); kw0 = dict(a.split('=', 1) for a in sys.argv[2:])
events, mib, step, qd = kw0.get('events', 'none,r,p,m,back,backp').split(','), int(kw0.get('mib', 32)), int(kw0.get('step', 16)), int(kw0.get('qd', 4))
N0 = mib * 256; NMAX = N0 + len(events) * step * 256
src = open(os.path.dirname(os.path.abspath(__file__)) + '/ret1.py').read(); src = src[:src.index("open(D + '/spec.yaml'")]
assert src.count("'--durable-blocks', '256'") == 1
src = src.replace("'--durable-blocks', '256'", "'--durable-blocks', str(N0)")
sys.argv = [sys.argv[0], B, 'expand', '1', 'window=%s' % kw0.get('window', '8s')]; exec(src)
from nvt import Host, Err, Gone
NQN, ids, rnd = 'nqn.2026-01.io.example:v1', (1, 2, 3), random.Random(int(kw0.get('seed', 1)))
def role():
    best = (0, 0)
    for i in ids:
        if 's%d' % i not in pr: continue
        s = get(i, '/status?volume=v1')
        if s and s.get('Healthy') and s.get('AuthorityRole') == 'primary': best = max(best, (s['Epoch'], i))
    return best
def ok():
    p = role()[1]
    if not p: return None
    s = peers(p); return p if len(s) == 2 and all(v == 'healthy' for v in s.values()) else None
def host(i, t=30): return Host((P(i, 3).split(':')[0], int(P(i, 3).split(':')[1])), NQN, timeout=t)
def nsze(h): return struct.unpack_from('<Q', h.identify(0, 1), 0)[0]
def store(i):
    """The bytes of the replica's store on the disk: the largest file under its root."""
    return max(os.path.getsize(os.path.join(a, f)) for a, _, c in os.walk('%s/s%d/store' % (D, i)) for f in c)
open(D + '/spec.yaml', 'w').write('nodes:\n' + ''.join('  - {server_id: s%d, data_addr: "%s", ctrl_addr: "%s"}\n' % (i, P(i, 0), P(i, 1)) for i in ids) +
    'volumes:\n  - id: v1\n    size_bytes: %d\n    replication_factor: 3\n    placements:\n' % (N0 * 4096) + ''.join('      - {server_id: s%d, replica_id: r%d}\n' % (i, i) for i in ids))
blk = lambda lba, gen: (b'%08d.%08d|' % (lba, gen) * 230)[:4096]
genof = lambda d: (int(d[:8]), int(d[9:17])) if d[8:9] == b'.' else (-1, 0) if not any(d) else (-1, -1)
sent, flushed = [0] * NMAX, [0] * NMAX     # per block: the newest generation given to the volume, and the newest one flushed; 0: none, the block reads zeros
cur, acks, waits_, errs, high, fails = [N0], [], [], {}, [0], []
conn = [None]                              # the guest's (host, replica): the target takes one login at a time, so watch() asks on its admin queue
stop = threading.Event()
def bad(s): fails.append(s); print('   FAIL ' + s, flush=True)
def guest():
    r, gen, h, slots, loose, flush, busy = random.Random(2), 0, None, [], [], None, set()   # slots: [lba, gen, begun, not before, cid or None]; loose: acknowledged and not flushed; flush: [what it covers, cid or None, not before]
    while True:
        now = time.time()
        if not stop.is_set():
            while len(slots) < qd:
                lba = r.randrange(cur[0]) if r.random() < 0.5 else r.randrange(max(0, cur[0] - step * 256), cur[0])   # half of them to the newest blocks
                if lba in busy: continue
                gen += 1; busy.add(lba); sent[lba] = gen; slots.append([lba, gen, now, 0, None])
        elif not slots and not flush: return
        elif now > stop.at + 40: return bad('the guest is not answered: %d writes, flush %s' % (len(slots), bool(flush)))
        if flush is None and loose and (len(loose) >= 16 or stop.is_set()): flush, loose = [loose, None, 0], []
        try:
            if h is None:
                for x in slots: x[4] = None
                if flush: flush[1] = None
                p = role()[1]
                if not p: time.sleep(0.05); continue
                h = host(p); conn[0] = (h, p)
            q = h.q[0]
            for x in slots:
                if x[4] is None and x[3] <= now: x[4] = q.submit(q.sqe(1, x[0], 1), blk(x[0], x[1]))
            if flush and flush[1] is None and flush[2] <= now: flush[1] = q.submit(q.sqe(0))
            if len(q.buf) < 8 and not select.select([q.s], [], [], 0.01)[0]: continue
            typ, _, _, _, plen = struct.unpack('<BBBBI', q.recv(8)); body = q.recv(plen - 8)
            if typ != 5: raise Gone('PDU type %#x' % typ)
            cid, st = struct.unpack_from('<HH', body, 12); st >>= 1; now = time.time()
            x = next((x for x in slots if x[4] == cid), None)
            if st & 0x7ff:
                errs[st & 0x7ff] = errs.get(st & 0x7ff, 0) + 1
                if st & 0x7ff == 0x80 and x: bad('block %d of %d is out of range' % (x[0], cur[0]))
                if x: x[3], x[4] = now + 0.02, None
                elif flush and flush[1] == cid: flush[1], flush[2] = None, now + 0.02
                if st & 0x7ff in (0x302, 0x303): conn[0] = None; h.close(); h = None; time.sleep(0.05)
            elif x: acks.append(now); waits_.append((now - x[2], x[2])); loose.append((x[0], x[1])); busy.discard(x[0]); slots.remove(x)
            elif flush and flush[1] == cid:
                for b, g in flush[0]: flushed[b] = max(flushed[b], g)
                flush = None
            if kw0.get('pace'): time.sleep(float(kw0['pace']))
        except Err as x: errs[x.status] = errs.get(x.status, 0) + 1; conn[0] = h = None; time.sleep(0.05)
        except Gone: conn[0] = h = None; time.sleep(0.05)
def watch():
    """What the guest's host is told of the size."""
    while not stop.is_set():
        c = conn[0]
        if c:
            try:
                n = nsze(c[0]); looks[0] += 1
                if n < high[0]: bad('r%d says that the namespace has %d blocks; a host has seen %d' % (c[1], n, high[0]))
                high[0] = max(high[0], n)
            except (Err, Gone): pass    # the guest finds out by itself
        time.sleep(0.05)
looks = [0]
def told(i):
    """What a replica without the guest tells a host of the size; None when it takes no host."""
    h = None
    try: h = host(i, 5); return nsze(h)
    except (Err, Gone, OSError): return None
    finally:
        if h: h.close()
def readback(p, who):
    h, wrong, n = None, [], cur[0]
    for t in range(200):
        try: h = host(p); break
        except (Err, Gone): time.sleep(0.05)
    if h is None: return bad('%s: r%d takes no host' % (who, p))
    if nsze(h) != n: bad('%s: r%d shows %d blocks of %d' % (who, p, nsze(h), n))
    for b in range(0, n, 8):        # 32 KiB, the most that one command may move
        d = h.q[0].read(b, 8)
        for x in range(8):
            l, g = genof(d[x * 4096:x * 4096 + 4096] if d[x * 4096 + 8:x * 4096 + 9] != b'.' else d[x * 4096:x * 4096 + 17])
            if l not in (b + x, -1) or l == -1 and (g != 0 or flushed[b + x]) or l != -1 and not flushed[b + x] <= g <= sent[b + x]: wrong.append((b + x, l, g, flushed[b + x], sent[b + x]))
    h.close()
    if wrong: bad('%s: %d of %d blocks are wrong, for example (block, its label, its generation, flushed, sent) %s' % (who, len(wrong), n, wrong[:4]))
    print('   read back from r%d (%s): %d blocks, %d wrong' % (p, who, n, len(wrong)), flush=True)
class Ask:
    """The command, in the background."""
    def __init__(self, blocks):
        self.t = time.time()
        self.p = subprocess.Popen([B + '/sw-block', 'ops', 'volume', 'expand', '--master', M, '--size-bytes', str(blocks * 4096), '--timeout', '90s', 'v1'], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, stdin=subprocess.DEVNULL)
    def end(self):
        self.out = self.p.communicate(timeout=120)[0].strip(); self.took = time.time() - self.t; return self.p.returncode
try:
    master(); time.sleep(0.5)
    for i in ids: vol(i)
    if not wait(ok, 60): sys.exit('the volume does not start %s %s' % (role(), D))
    first = store(1); w = threading.Thread(target=watch, daemon=True); th = threading.Thread(target=guest, daemon=True); w.start(); th.start(); time.sleep(2)
    for n, ev in enumerate(events):
        e0, p = role(); others = [i for i in ids if i != p]; v = rnd.choice(others); at = rnd.uniform(0, 0.4); want = N0 + (n + 1) * step * 256; a0, w0, errs0 = len(acks), len(waits_), dict(errs)
        if ev in ('back', 'backp'): kill('s%d' % v); time.sleep(float(kw0.get('gone', 10)))   # longer than the window: it no longer counts as reporting
        if high[0] != cur[0]: bad('before round %d hosts see %d blocks, not %d' % (n + 1, high[0], cur[0]))
        ask = Ask(want)
        if ev in ('r', 'p', 'm'):
            time.sleep(at); s = {'r': 's%d' % v, 'p': 's%d' % p, 'm': 'm'}[ev]; kill(s); time.sleep(0.3)
            master() if s == 'm' else vol(int(s[1]))
        rc = ask.end()
        if rc: bad('expand to %d blocks: exit %d after %.1f s: %s' % (want, rc, ask.took, ask.out[:300])); break
        tell = lambda: {i: told(i) for i in ids if 's%d' % i in pr and i != role()[1]}
        say = tell(); note = '; the others tell %s' % say   # one that has just started again may not have reported yet, so the command did not wait for it
        if not wait(lambda: all(z in (None, want) for z in say.values()) or say.update(tell()), 2): bad('2 s after the command a replica tells hosts another size than %d blocks: %s' % (want, say))
        cur[0] = want; time.sleep(3)
        if ev == 'back':
            small = store(v); vol(v); t = time.time(); z = wait(lambda: told(v), 60); note += '; r%d is back with a store of %d bytes and tells %s blocks %.1f s later' % (v, small, z, time.time() - t)
            if z != want: bad('r%d is back and tells hosts %s blocks, not %d' % (v, z, want))
        if ev == 'backp':
            small = store(v); vol(v); time.sleep(rnd.uniform(0, 0.5)); kill('s%d' % p); tk = time.time()
            nxt = wait(lambda: (lambda r: r[1] if r[1] not in (0, p) else None)(role()), 90)
            note += '; r%d (was away) and r%d are left: r%s is the primary %.1f s after r%d was killed' % (v, [i for i in others if i != v][0], nxt, time.time() - tk, p)
            time.sleep(max(0, 12 - (time.time() - tk))); vol(p)
        t1 = time.time(); whole_ = wait(ok, 90); t2 = time.time()
        sizes = wait(lambda: (lambda z: z if min(z.values()) >= first + (want - N0) * 4096 else None)({i: store(i) for i in ids}), 30) or {i: store(i) for i in ids}
        if not whole_: bad('not all replicas are healthy again: %s %s' % (role(), peers(role()[1] or 1)))
        if min(sizes.values()) < first + (want - N0) * 4096: bad('a store is still small: %s' % sizes)
        e1, p1 = role(); new = {hex(a): b - errs0.get(a, 0) for a, b in sorted(errs.items()) if b != errs0.get(a, 0)}
        print('round %d %-5s%s: %d -> %d MiB in %.2f s; %s after %.1f s; the longest wait of a write %.2f s, %d writes; refusals %s; primary r%d@%d (was r%d@%d)%s' % (n + 1, ev, ' (%.2f s after it)' % at if ev in ('r', 'p', 'm') else '', (want - step * 256) / 256, want / 256, ask.took,
            'all healthy' if whole_ else 'NOT healthy', t2 - t1, max([x for x, _ in waits_[w0:]] or [0]), len(acks) - a0, new, p1, e1, p, e0, note), flush=True)
        if not whole_: break
        time.sleep(2)
    stop.at = time.time(); stop.set(); th.join(60); w.join(10)
    left, p, turn = set(ids), role()[1], 0
    while not fails and left and turn < 8:     # each replica in turn
        readback(p, 'as primary @%d' % role()[0]); left.discard(p); turn += 1
        if not left: break
        if not wait(ok, 60): bad('not healthy before the next turn: %s %s' % (role(), peers(p))); break
        time.sleep(3); kill('s%d' % p); nxt = wait(lambda: (lambda r: r[1] if r[1] not in (0, p) else None)(role()), 90)
        if not nxt: bad('no primary after r%d was killed' % p); break
        time.sleep(1); vol(p); p = nxt
    if left and not fails: print('   r%s had no turn as the primary' % sorted(left), flush=True)
    print('RESULT %s: %s; %d writes, refusals %s; the host saw %d blocks at the end, in %d looks' % (os.path.basename(B), '%d FAILED: %s' % (len(fails), '; '.join(fails)[:400]) if fails else 'ok', len(acks), {hex(a): b for a, b in sorted(errs.items())}, high[0], looks[0]), flush=True)
finally:
    stop.at = time.time(); stop.set()
    for n in list(pr): kill(n)
    print('   ' + D)
