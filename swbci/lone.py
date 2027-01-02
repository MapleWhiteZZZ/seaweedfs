#!/usr/bin/env python3
"""lone.py <bin dir> [away=2|1] [window=2s] [args=…]: does a restarted primary that is alone acknowledge a durable write (sync-quorum, three replicas), and is that write there at the next primary?
1 three healthy replicas, block 0 = 'A' written with FUA; 2 the <away> supporting replicas die and stay away longer than the freshness window; 3 the primary's process restarts;
4 if it serves: block 0 = 'B' with FUA; 5 it dies for good, the others come back: what does the next primary have?"""
import collections, os, shutil, sys, time
T = os.path.expanduser('~/.cache/gotmp/swblock/tools'); sys.path.insert(0, T)
B = os.path.abspath(sys.argv[1]); kw = dict(a.split('=', 1) for a in sys.argv[2:]); mine = kw; W0 = kw.get('window', '2s'); away = int(kw.get('away', 2)); extra = kw.get('args', '').split()
src = open(T + '/ret1.py').read(); src = src[:src.index("sums = collections.Counter()")]
sys.argv = [T + '/ret1.py', B, 'lone', '1', 'window=' + W0]; exec(src)
kw = mine
from nvt import Host, Err, Gone
real = spawn
def spawn(name, args): real(name, args + (extra if name.startswith('s') else []))
def host(i): a = P(i, 3).split(':'); return Host((a[0], int(a[1])), 'nqn.2026-01.io.example:v1')
def say(*a): print(*a, flush=True)
def st(i):
    s = get(i, '/status?volume=v1') or {}
    return {k: s.get(k) for k in ('AuthorityRole', 'Healthy', 'Epoch', 'EndpointVersion')}
try:
    master(); time.sleep(0.5)
    for i in (1, 2, 3): vol(i)
    if not wait(whole, 60): sys.exit('the volume does not start')
    p = primary(); rest = [i for i in (1, 2, 3) if i != p]; h = host(p); h.q[0].write(0, b'A' * 4096, fua=True); h.close(); say('r%d is the primary, A written with FUA; peers %s' % (p, peers(p)))
    gone = rest[:away]
    for i in gone: kill('s%d' % i)
    time.sleep(win * 2 + 2); say('away: %s; the primary meanwhile: %s peers %s' % (['r%d' % i for i in gone], st(p), peers(p)))
    try: h = host(p); h.q[0].write(0, b'a' * 4096, fua=True); say('   the running primary ACKNOWLEDGES a FUA write')
    except (Err, Gone) as e: say('   the running primary answers a FUA write with: %s' % e)
    kill('s%d' % p); vol(p); t = time.time(); n = wait(primary, 40)
    say('r%d restarted: primary r%s after %.1f s, %s peers %s' % (p, n, time.time() - t, st(p), peers(p)))
    ack = False; end = time.time() + 20; last = None
    while n and time.time() < end and not ack:
        try: h = host(n); h.q[0].write(0, b'B' * 4096, fua=True); ack = True
        except (Err, Gone) as e: last = e; time.sleep(0.5)
    say('   B with FUA: %s; peers %s' % ('ACKNOWLEDGED %.1f s after the restart' % (time.time() - t) if ack else 'not acknowledged in 20 s (%s)' % last, peers(n or p)))
    kill('s%d' % p); time.sleep(win * 2 + 1)
    for i in gone: vol(i)
    t = time.time(); m = wait(primary, 60)
    if not m: say('r%d is gone for good, %s are back: no primary in 60 s' % (p, gone))
    else:
        d = None; why = collections.Counter(); end = time.time() + float(kw.get("read", 90))
        while d is None and time.time() < end:
            try: h = host(m); d = h.q[0].read(0, 1)  # h stays: a host object that goes closes its admin connection, and the target then ends the login
            except (Err, Gone) as e: why[str(e)] += 1; time.sleep(0.2)
        say('r%d is gone for good: r%d is the primary after %.1f s and reads %r in block 0; refused before: %s; %s peers %s' % (p, m, time.time() - t, d and d[:1], dict(why), st(m), peers(m)))
        say('RESULT: %s' % ('B was not acknowledged' if not ack else 'NOT CHECKED: the next primary does not answer a read' if d is None else 'nothing lost: B is there' if d[:1] == b'B' else 'AN ACKNOWLEDGED WRITE IS LOST'))
finally:
    for n in list(pr): kill(n)
    for f in ('m',) + (('s1', 's2', 's3') if kw.get('logs') else ()): os.path.exists('%s/%s.log' % (D, f)) and shutil.copy('%s/%s.log' % (D, f), os.path.expanduser('~/.cache/gotmp/swblock/runs/agents/durable/out/lone-%s.log' % f))
    if not kw.get('keep'): shutil.rmtree(D, ignore_errors=True)
