#!/usr/bin/env python3
"""disk.py <bin dir> [window=2s] [secs=40] [args=…] [logs=tag] [early=1]: the disk of the primary fails while a guest writes (three replicas, sync-quorum, user space only).
The guest is connected to all three replicas before the failure, as a host with NVMe multipath is: a path error sends it to the next replica, any other error is the guest's. early=1: it is connected to the primary only, so the disk fails right after the volume was made.
The failure: a file size limit of 0 on the running process of the primary (its own child process), so each write of a file fails with EFBIG, as a dead disk fails with EIO; the process, its connections and its heartbeats go on.
Prints what the guest gets, who is the primary after how long, and whether each write that was acknowledged (with FUA) is there."""
import collections, os, resource, shutil, subprocess, sys, threading, time
T = os.path.expanduser('~/.cache/gotmp/swblock/tools'); sys.path.insert(0, T)
B = os.path.abspath(sys.argv[1]); kw = dict(a.split('=', 1) for a in sys.argv[2:]); W0 = kw.get('window', '2s'); extra = kw.get('args', '').split(); secs = float(kw.get('secs', 40))
KW = kw; src = open(T + '/ret1.py').read(); src = src[:src.index("sums = collections.Counter()")]
sys.argv = [T + '/ret1.py', B, 'disk', '1', 'window=' + W0]; exec(src)
from nvt import Host, Err, Gone
def copy(pipe, path):
    with open(path, 'ab', 0) as f:
        for l in pipe: f.write(l)
def spawn(name, args):                       # the log goes through a pipe: the limit is for the files that the process itself writes
    if name[0] == 's': args = args + extra
    pr[name] = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, cwd=D)
    threading.Thread(target=copy, args=(pr[name].stdout, '%s/%s.log' % (D, name)), daemon=True).start()
def host(i): a = P(i, 3).split(':'); return Host((a[0], int(a[1])), 'nqn.2026-01.io.example:v1', timeout=15)
def say(*a): print(*a, flush=True)
blk = lambda b, g: (b'%06d.%06d|' % (b, g) * 300)[:4096]
try:
    master(); time.sleep(0.5)
    for i in (1, 2, 3): vol(i)
    p = wait(whole, 60)
    if not p: sys.exit('the volume does not start')
    hs = {}; th = [threading.Thread(target=lambda i=i: hs.__setitem__(i, host(i))) for i in ((p,) if KW.get('early') else (1, 2, 3))]; [x.start() for x in th]; [x.join() for x in th]
    have = {}; gen = 0; at = p
    for b in range(200): gen += 1; hs[p].q[0].write(b, blk(b, gen), fua=True); have[b] = gen
    say('%s: r%d is the primary; 200 writes with FUA acknowledged; now its disk fails' % (os.path.basename(B), p))
    resource.prlimit(pr['s%d' % p].pid, resource.RLIMIT_FSIZE, (0, resource.prlimit(pr['s%d' % p].pid, resource.RLIMIT_FSIZE)[1])); t = time.time()
    errs, tried, first = collections.Counter(), 0, None
    while time.time() < t + secs and first is None:
        tried += 1; b = gen % 256; gen += 1
        try:
            if at not in hs: hs[at] = host(at)
            hs[at].q[0].write(b, blk(b, gen), fua=True); have[b] = gen; first = time.time() - t
        except Err as e:
            errs['r%d %#x' % (at, e.status)] += 1; time.sleep(0.02)
            if e.status & 0x700 == 0x300: at = at % 3 + 1
        except (Gone, OSError) as e:
            errs['r%d %s' % (at, type(e).__name__)] += 1; time.sleep(0.05)
            try: hs[at] = host(at)
            except (Gone, Err, OSError): at = at % 3 + 1
    s = get(p, '/status?volume=v1') or {}
    say('   the guest: %d tries, answers %s; %s' % (tried, dict(errs), 'the first write acknowledged %.2f s after the failure, by r%d' % (first, at) if first else 'NO write acknowledged in %.0f s' % secs))
    say('   r%d after it: %s' % (p, {k: s.get(k) for k in ('Healthy', 'FrontendPrimaryReady', 'AuthorityRole', 'NotReadyReason', 'UnhealthyReason')}))
    if first:
        bad = [b for b, g in have.items() if hs[at].q[0].read(b, 1)[:14] != b'%06d.%06d|' % (b, g)]
        say('   read back at r%d: %d blocks, %d wrong; its peers %s' % (at, len(have), len(bad), peers(at)))
    else: say('   the primary is still r%s' % primary())
finally:
    for n in list(pr): kill(n)
    if KW.get('logs'):
        time.sleep(0.3)
        for f in ('m', 's1', 's2', 's3'): shutil.copy('%s/%s.log' % (D, f), os.path.expanduser('~/.cache/gotmp/swblock/runs/agents/durable/out/disk-%s-%s-%s.txt' % (os.path.basename(B), KW['logs'], f)))
    shutil.rmtree(D, ignore_errors=True)
