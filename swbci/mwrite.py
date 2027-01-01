#!/usr/bin/env python3
"""mwrite.py <bin dir> [rounds=6] [away=3] [after=12] [hb=2s] [hb1=5s]: blockmaster is stopped for <away> seconds and started again while the guest writes and flushes all the time.
Three replicas (sync-quorum), heartbeats every 2 s (hb1: those of replica 1, the first primary), freshness window 8 s. Per round: how long the longest write+flush took, how many failed (as the guest sees it: a status that a Linux host retries is
retried here too, 5 times, 1 s apart), and which data ports are open at the end. After a round in which a replica stayed out, it is restarted."""
import json, os, shutil, subprocess, sys, threading, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
B = os.path.abspath(sys.argv[1]); kw0 = dict(a.split('=', 1) for a in sys.argv[2:])
rounds, away, after = int(kw0.get('rounds', 6)), float(kw0.get('away', 3)), float(kw0.get('after', 12))
one = open(os.path.dirname(os.path.abspath(__file__)) + '/ret1.py').read(); one = one[:one.index("sums = collections.Counter()")]
sys.argv = [sys.argv[0], B, 'mwrite', '1', 'window=8s'] + ['%s=%s' % (k, v) for k, v in dict({'hb': '2s'}, **kw0).items() if k.startswith('hb')]; exec(one)
rounds = int(kw0.get('rounds', 6))
from nvt import Host, Err
def one_write(st, i):
    """one guest write and flush; the kernel's five retries"""
    err = None
    for k in range(6):
        try:
            if st['h'] is None: p = primary(); a = P(p, 3).split(':'); st['h'] = Host((a[0], int(a[1])), 'nqn.2026-01.io.example:v1')
            st['h'].q[0].write(i % 64, bytes([1 + i % 250]) * 4096); st['h'].q[0].flush(); return None
        except Err as e: err = str(e); time.sleep(1)  # the target asks for 1 s (CRD 2)
        except (OSError, TypeError, AssertionError) as e: err = repr(e); st['h'] = None; time.sleep(0.2)
    st['h'] = None  # the guest gave up: as after a remount, the next write looks for the primary
    return err
lineof = lambda: (lambda p: (p, (get(p, '/status?volume=v1') or {}).get('Epoch')) if p else (0, 0))(primary())
try:
    master(); time.sleep(0.5)
    for i in (1, 2, 3): vol(i)
    if not wait(whole, 40): sys.exit('the volume does not start')
    st = {'h': None}; n = 0; bad_rounds = stuck = moved = 0
    for r in range(rounds):
        lat, errs = [], []
        def run(secs):
            global n
            end = time.time() + secs
            while time.time() < end:
                t = time.time(); e = one_write(st, n); n += 1; lat.append((time.time() - t, t - t0))
                if e: errs.append((t - t0, e))
                time.sleep(0.05)
        was = lineof(); t0 = time.time(); run(1); kill('m'); run(away); master(); run(after)
        ports = [port(i) for i in (1, 2, 3)]; w = max(lat); now = lineof(); p = now[0]; moved += now != was
        print('round %d: %d writes, the longest took %.1f s (begun %.1f s after the start; blockmaster was away from 1.0 to %.1f s), %d failed%s; primary r%s@%s, was r%s@%s; data ports open %s' %
              (r + 1, len(lat), w[0], w[1], 1 + away, len(errs), (', first at %.1f s: %s' % errs[0]) if errs else '', *now, *was, ports), flush=True)
        bad_rounds += bool(errs)
        out = [i for i in (1, 2, 3) if i != p and not port(i)]
        if out:
            stuck += 1
            for i in out: kill('s%d' % i); vol(i)
        if not wait(whole, 30): print('   not whole after a restart of', out, peers(primary() or 1), flush=True)
    print('RESULT %s: %d rounds, writes failed in %d, the running primary was replaced in %d, a running replica was left out in %d' % (os.path.basename(B), rounds, bad_rounds, moved, stuck), D)
finally:
    for x in list(pr): kill(x)
