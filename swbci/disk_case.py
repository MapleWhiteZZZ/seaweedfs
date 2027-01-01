#!/usr/bin/env python3
"""disk_case.py <bin dir> late|lone|two [logs=tag]: the disk of the primary fails while no other replica can take over at once (user space only).
late  three replicas; one that lags (stopped while 100 writes are acknowledged) is back, the one that has every write is stopped for 8 s: nobody may take over, and then the one with every write is there
lone  three replicas; one is gone (killed); after 8 s it starts again
two   two replicas; the other one is gone (killed); after 8 s it starts again
Every 0.5 s: does a read and does a write (FUA) get an answer, from each replica. At the end every acknowledged write is read back."""
import os, resource, shutil, signal, subprocess, sys, threading, time
T = os.path.expanduser('~/.cache/gotmp/swblock/tools'); sys.path.insert(0, T)
B = os.path.abspath(sys.argv[1]); what = sys.argv[2]; KW = dict(a.split('=', 1) for a in sys.argv[3:]); N = 2 if what == 'two' else 3; ALL = tuple(range(1, N + 1))
src = open(T + '/ret1.py').read(); src = src[:src.index("sums = collections.Counter()")]
if N == 2:
    for a, b in (("'--expected-slots-per-volume', '3'", "'--expected-slots-per-volume', '2'"), ('replication_factor: 3', 'replication_factor: 2'), ('(1, 2, 3)', '(1, 2)'), ('len(s) == 2', 'len(s) == 1')):
        assert a in src, a
        src = src.replace(a, b)
sys.argv = [T + '/ret1.py', B, 'diskcase', '1']; exec(src)
from nvt import Host, Err, Gone
def copy(pipe, path):
    with open(path, 'ab', 0) as f:
        for l in pipe: f.write(l)
def spawn(name, args):                       # the log goes through a pipe: the limit is for the files that the process itself writes
    pr[name] = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, cwd=D)
    threading.Thread(target=copy, args=(pr[name].stdout, '%s/%s.log' % (D, name)), daemon=True).start()
def host(i): a = P(i, 3).split(':'); return Host((a[0], int(a[1])), 'nqn.2026-01.io.example:v1', timeout=3)
def say(*a): print(*a, flush=True)
blk = lambda b, g: (b'%06d.%06d|' % (b, g) * 300)[:4096]
hs = {}; have = {}; gen = 0
def io(i, f):
    try:
        if i not in hs: hs[i] = host(i)
        f(hs[i].q[0]); return 'ok'
    except Err as e: return '%#x' % e.status
    except (Gone, OSError) as e: hs.pop(i, None); return type(e).__name__
def put(i, b):
    global gen
    gen += 1; g = gen; r = io(i, lambda q: q.write(b, blk(b, g), fua=True))
    if r == 'ok': have[b] = g
    return r
def wrong(i, b):
    d = []
    r = io(i, lambda q: d.append(q.read(b, 1)[:14]))
    return r if r != 'ok' else None if d[0] == b'%06d.%06d|' % (b, have[b]) else 'WRONG'
def epochs(): return {i: (lambda s: (s.get('Epoch'), s.get('AuthorityRole'), bool(s.get('Healthy'))) if s else None)(get(i, '/status?volume=v1')) for i in ALL}
def stop(i, s): pr['s%d' % i].send_signal(s)
try:
    master(); time.sleep(0.5)
    for i in ALL: vol(i)
    p = wait(whole, 60)
    if not p: sys.exit('the volume does not start')
    rest = [i for i in ALL if i != p]; lag, full = rest[-1], rest[0]
    for b in range(100): assert put(p, b) == 'ok'
    if what == 'late': stop(lag, signal.SIGSTOP)
    else: kill('s%d' % lag)
    acked = 0; end = time.time() + 20
    for b in range(100, 200):
        while N == 3 and time.time() < end and put(p, b) != 'ok': time.sleep(0.05)
        acked += b in have
    say('%s %s: r%d is the primary, r%d %s; %d writes acknowledged since; now the disk of r%d fails' % (os.path.basename(B), what, p, lag, 'was stopped' if what == 'late' else 'is gone', acked, p))
    time.sleep(3)                            # the away one is known as away
    say('   before: read at the primary %s, write %s' % (wrong(p, 5) or 'right', put(p, 250)))
    if what == 'late': stop(full, signal.SIGSTOP)
    resource.prlimit(pr['s%d' % p].pid, resource.RLIMIT_FSIZE, (0, resource.prlimit(pr['s%d' % p].pid, resource.RLIMIT_FSIZE)[1])); t = time.time()
    say('   the write that meets it: %s' % put(p, 251))
    if what == 'late': stop(lag, signal.SIGCONT)
    back = None; first = None; seen = []
    while time.time() < t + 60 and first is None:
        if back is None and time.time() > t + 8:
            say('   at 8 s: (epoch, role, healthy) %s' % epochs())
            if what == 'late': stop(full, signal.SIGCONT)
            else: vol(lag)
            back = time.time()
        for i in ALL:
            if what == 'late' and back is None and i == full or what != 'late' and back is None and i == lag: continue
            r, w = wrong(i, 5) or 'right', put(i, 252)
            s = 'r%d: read %s, write %s' % (i, r, w)
            if s not in seen: seen.append(s); say('   %5.1f s  %s' % (time.time() - t, s))
            if w == 'ok': first = (time.time(), i); break
        time.sleep(0.5)
    if first:
        at = first[1]; bad = [(b, w) for b in sorted(have) for w in [wrong(at, b)] if w]
        say('   r%d takes writes %.1f s after the other one was back (%.1f s after the failure); %d blocks read back there, not right: %s; %s' % (at, first[0] - back if back else -1, first[0] - t, len(have), bad[:5], epochs()))
    else: say('   NO write acknowledged in 60 s, %.0f s after the other one was back; %s; peers of r%d %s' % (time.time() - back, epochs(), p, peers(p)))
finally:
    for n in list(pr):
        try: pr[n].send_signal(signal.SIGCONT)
        except OSError: pass
        kill(n)
    time.sleep(0.3)
    for f in ['m'] + ['s%d' % i for i in ALL]: shutil.copy('%s/%s.log' % (D, f), os.path.expanduser('~/.cache/gotmp/swblock/runs/agents/durable/out/case-%s-%s-%s-%s.txt' % (what, os.path.basename(B), KW.get('logs', '0'), f)))
    shutil.rmtree(D, ignore_errors=True)
