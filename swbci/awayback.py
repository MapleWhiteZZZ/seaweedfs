#!/usr/bin/env python3
"""awayback.py <bin dir> <m01verify> [mib=256] [fill=0.5] [chunks=6] [n=3000] [window=8s]: what a rebuild costs, and whether it leaves equal blocks. User space only.
Three replicas (sync-quorum) of one volume, the first <fill> of it written. Then, each on the state that the one before left:
  away    a supporting replica gets a SIGKILL; <n> writes of random 4 KiB blocks go into <chunks> chunks of 4 MiB, one of them never written before; it starts again
  new     the other supporting replica gets a SIGKILL and loses its directory; it starts with an empty one
  former  the primary gets a SIGKILL in the middle of writes; another one takes over and gets <n> more writes; the former primary starts again
Prints per step: the time from the start of the process until all are healthy, what the primary says that it sent, the bytes that the primary's process wrote meanwhile (sockets and files), and the space of the replica's file.
At the end all processes are stopped, and each store is read offline (m01verify) and compared with what the guest wrote."""
import os, random, re, shutil, signal, struct, subprocess, sys, time
sys.path.insert(0, os.path.expanduser('~/.cache/gotmp/swblock/tools'))
B, VER = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]); kw0 = dict(a.split('=', 1) for a in sys.argv[3:])
mib, fill, chunks, n = int(kw0.get('mib', 256)), float(kw0.get('fill', 0.5)), int(kw0.get('chunks', 6)), int(kw0.get('n', 3000))
N, CB = mib * 256, 1024
src = open(os.path.expanduser('~/.cache/gotmp/swblock/tools/ret1.py')).read(); src = src[:src.index("open(D + '/spec.yaml'")]
assert src.count("'--durable-blocks', '256'") == 1
src = src.replace("'--durable-blocks', '256'", "'--durable-blocks', str(N)")
sys.argv = [sys.argv[0], B, 'awayback', '1', 'window=%s' % kw0.get('window', '8s')]; exec(src)
from nvt import Host, Err, Gone
ids = (1, 2, 3)
def role():
    best = (0, 0)
    for i in ids:
        s = get(i, '/status?volume=v1') if 's%d' % i in pr else None
        if s and s.get('Healthy') and s.get('AuthorityRole') == 'primary': best = max(best, (s['Epoch'], i))
    return best
def ok():
    e, p = role()
    if not p: return None
    s = peers(p); return p if len(s) == 2 and all(v == 'healthy' for v in s.values()) else None
def host(i): return Host((P(i, 3).split(':')[0], int(P(i, 3).split(':')[1])), 'nqn.2026-01.io.example:v1', timeout=30)
open(D + '/spec.yaml', 'w').write('nodes:\n' + ''.join('  - {server_id: s%d, data_addr: "%s", ctrl_addr: "%s"}\n' % (i, P(i, 0), P(i, 1)) for i in ids) +
    'volumes:\n  - id: v1\n    size_bytes: %d\n    replication_factor: 3\n    placements:\n' % (N * 4096) + ''.join('      - {server_id: s%d, replica_id: r%d}\n' % (i, i) for i in ids))
blk = lambda lba, gen: (b'%08d.%08d|' % (lba, gen) * 230)[:4096]
model = [0] * N              # the generation that each block must hold; 0: never written
gen = [0]
rnd = random.Random(1)
def put(h, lbas, qd=16, size=1):
    """Writes of <size> blocks, qd in flight, then a flush. A refused one is repeated."""
    q, fly, todo = h.q[0], {}, list(lbas)
    while todo or fly:
        while todo and len(fly) < qd:
            b = todo.pop(0); gen[0] += 1; d = b''.join(blk(x, gen[0]) for x in range(b, b + size))
            fly[q.submit(q.sqe(1, b, size), d)] = (b, gen[0], d)
        typ, _, _, _, plen = struct.unpack('<BBBBI', q.recv(8)); body = q.recv(plen - 8)
        if typ == 9:
            cid, ttag, off, ln = struct.unpack_from('<HHII', body, 0); q.send(struct.pack('<BBBBIHHIII', 6, 4, 24, 24, 24 + ln, cid, ttag, off, ln, 0) + fly[cid][2][off:off + ln]); continue
        cid, st = struct.unpack_from('<HH', body, 12); b, g, d = fly.pop(cid); st >>= 1
        if st & 0x7ff: errs[st & 0x7ff] = errs.get(st & 0x7ff, 0) + 1; todo.append(b); time.sleep(0.003); continue
        for x in range(b, b + size): model[x] = max(model[x], g)
    for k in range(400):
        try: q.flush(); return
        except Err as x: errs[x.status] = errs.get(x.status, 0) + 1; time.sleep(0.05)
    sys.exit('the flush is refused for 20 s %s' % D)
errs = {}
wchar = lambda i: int(re.search(r'wchar: (\d+)', open('/proc/%d/io' % pr['s%d' % i].pid).read()).group(1))
space = lambda i: os.stat('%s/s%d/store/v1.bin' % (D, i)).st_blocks * 512 / 1048576
def lsns(p, r):
    for x in (get(p, '/status/peers?volume=v1') or {}).get('Peers') or []:
        if x['ReplicaID'].startswith('r%d' % r): return x
def back(what, r):
    """Starts replica r and waits until all are healthy."""
    p = role()[1]; w0, size = wchar(p), os.path.getsize('%s/s%d.log' % (D, p)); before = space(r) if os.path.exists('%s/s%d/store/v1.bin' % (D, r)) else 0
    t = time.time(); vol(r)
    done = wait(ok, 180); t = time.time() - t; w = wchar(p) - w0
    log = open('%s/s%d.log' % (D, p), errors='replace').read()[size:]
    sent = re.findall(r'sends (\d+) of (\d+) blocks', log); dec = sorted(set(re.findall(r'Decision=(\w+)', log)) - {'none', 'unknown'})
    print('%-10s %-7s all healthy after %6.2f s%s; decided %s; the primary sends %s blocks and wrote %7.1f MiB; the replica\'s file %.0f -> %.0f MiB, the primary\'s %.0f MiB' % (os.path.basename(B), what, t, '' if done else ' (NOT healthy)', '/'.join(dec) or '-',
        ', '.join('%s of %s' % x for x in sent) or 'all?', w / 1048576, before, space(r), space(p)), flush=True)
    return done
def some(used):
    """n random blocks inside a few chunks: some that were written before, and one that was not."""
    c = rnd.sample(range(used), chunks - 1) + [fresh.pop(0)]
    return rnd.sample([x * CB + y for x in c for y in range(CB)], n)
try:
    master(); time.sleep(0.5)
    for i in ids: vol(i)
    if not wait(ok, 60): sys.exit('the volume does not start %s %s' % (role(), D))
    used = int(N * fill) // CB; fresh = list(range(used, N // CB))
    p = role()[1]; h = host(p); put(h, range(0, used * CB, 8), 32, 8)
    if not wait(ok, 30): sys.exit('not healthy after the fill %s' % D)
    time.sleep(1); print('%-10s volume %d MiB, %d MiB written, files %s MiB' % (os.path.basename(B), mib, used * 4, '/'.join('%.0f' % space(i) for i in ids)), flush=True)
    r, r2 = [i for i in ids if i != p]      # a third start of one process within 10 minutes would count as a crash loop
    kill('s%d' % r); time.sleep(0.5); put(h, some(used)); time.sleep(4); back('away', r)
    kill('s%d' % r2); shutil.rmtree('%s/s%d' % (D, r2)); time.sleep(0.5); put(h, some(used)); time.sleep(4); back('new', r2); t_back = time.time(); time.sleep(float(kw0.get('rest', 10)))
    # the former primary: killed with writes in flight, so its log may have a tail of its own
    q = h.q[0]; tail = [(b, blk(b, gen[0] + 1 + k)) for k, b in enumerate(some(used)[:32])]
    maybe = {}
    for b, d in tail: gen[0] += 1; maybe.setdefault(b, set()).add(gen[0]); q.submit(q.sqe(1, b, 1), d)
    kill('s%d' % p); old, t = p, time.time()
    nxt = wait(lambda: role()[1], 90)
    print('%-10s %s' % (os.path.basename(B), 'r%d takes over %.1f s after the primary got a SIGKILL, %.0f s after the last rebuild' % (nxt, time.time() - t, t - t_back) if nxt else 'NO next primary in 90 s'), flush=True)
    if not nxt: sys.exit('no next primary %s' % D)
    h = host(nxt)
    for b, gs in maybe.items():   # one of them may have come through: write the block again
        model[b] = 0
    put(h, sorted(maybe)); put(h, some(used)); time.sleep(4); back('former', old)
    for i in ids: pr['s%d' % i].send_signal(signal.SIGTERM)
    for i in ids: pr.pop('s%d' % i).wait(30)
    step = 16384; res = {i: 'equal' for i in ids}
    for at in range(0, N, step):
        with open(D + '/want', 'wb') as f:
            for b in range(at, min(N, at + step)): f.write(blk(b, model[b]) if model[b] else b'\0' * 4096)
        for i in ids:
            x = subprocess.run([VER, '--walstore', '%s/s%d/store/v1.bin' % (D, i), '--lba-start', str(at), '--lba-count', str(min(N, at + step) - at), '--expected-file', D + '/want'], capture_output=True, text=True)
            if x.returncode: res[i] = 'DIFFERENT at %d+: %s' % (at, (x.stdout + x.stderr).strip()[-300:])
    print('%-10s offline: %s; refused commands %s' % (os.path.basename(B), '; '.join('r%d %s' % x for x in res.items()), {hex(a): b for a, b in sorted(errs.items())}))
finally:
    for x in list(pr): kill(x)
    print('   ' + D)
    if 'res' in globals() and all(v == 'equal' for v in res.values()):
        for i in ids: shutil.rmtree('%s/s%d' % (D, i), ignore_errors=True)
        if os.path.exists(D + '/want'): os.unlink(D + '/want')
