#!/usr/bin/env python3
"""lone2.py <bin dir> [window=2s] [args=…] [cut=1|0] [logs=1]: can a primary get its assignment without its peers, and does it then acknowledge durable writes that only it has (sync-quorum, three replicas)?
1 three healthy replicas, block 0 = 'A' with FUA. 2 the primary's process restarts; blockmaster issues the line again for the new process. 3 blockmaster is killed before that line reaches the process (the way to
blockmaster is a forwarder that holds it) and starts again. 4 cut=1: the other two replicas cannot reach the new blockmaster for now; cut=0: all three connect again as fast as they do.
5 what does the primary answer to a FUA write of 'B', which peers does it have? 6 it dies for good, the others are reachable: what does the next primary have?"""
import os, shutil, socket, sys, threading, time
T = os.path.expanduser('~/.cache/gotmp/swblock/tools'); sys.path.insert(0, T)
B = os.path.abspath(sys.argv[1]); kw = dict(a.split('=', 1) for a in sys.argv[2:]); W0 = kw.get('window', '2s'); extra = kw.get('args', '').split(); cut = kw.get('cut', '1') == '1'
KW = kw; src = open(T + '/ret1.py').read(); src = src[:src.index("sums = collections.Counter()")]
sys.argv = [T + '/ret1.py', B, 'lone2', '1', 'window=' + W0]; exec(src)
from nvt import Host, Err, Gone
class Link:
    """the way of one replica to blockmaster"""
    def __init__(s, i): s.i, s.cut, s.watch, s.held, s.open = i, False, False, threading.Event(), set(); s.l = socket.create_server(('127.0.0.1', 0)); s.addr = '127.0.0.1:%d' % s.l.getsockname()[1]; threading.Thread(target=s.serve, daemon=True).start()
    def pump(s, a, b, down):
        facts = 0; me = P(s.i, 0).encode()
        try:
            while True:
                d = a.recv(1 << 20)
                if not d: break
                if down and s.watch and me in d:   # an assignment names the replica's own data address
                    facts += 1
                    if facts == 2: s.held.set(); s.watch = False; print('   the line for the new process is on its way: held', flush=True); break
                b.sendall(d)
        except OSError: pass
        if not s.held.is_set() or not down:
            for x in (a, b):
                try: x.shutdown(socket.SHUT_RDWR)
                except OSError: pass
    def serve(s):
        while True:
            k, _ = s.l.accept()
            if s.cut: k.close(); continue
            try: u = socket.create_connection(tuple([M.split(':')[0], int(M.split(':')[1])]), 3); u.settimeout(None)
            except OSError: k.close(); continue
            s.open |= {k, u}
            for x, y, down in ((k, u, False), (u, k, True)): threading.Thread(target=s.pump, args=(x, y, down), daemon=True).start()
    def drop(s):
        for x in list(s.open):
            try: x.shutdown(socket.SHUT_RDWR)
            except OSError: pass
        s.open.clear()
links = {i: Link(i) for i in (1, 2, 3)}; real = spawn
def spawn(name, args):
    if name.startswith('s'): args = [links[int(name[1:])].addr if a == M else a for a in args] + extra
    real(name, args)
def host(i): a = P(i, 3).split(':'); return Host((a[0], int(a[1])), 'nqn.2026-01.io.example:v1', timeout=15)
def say(*a): print(*a, flush=True)
def st(i): s = get(i, '/status?volume=v1') or {}; return {k: s.get(k) for k in ('AuthorityRole', 'Healthy', 'Epoch', 'EndpointVersion')}
try:
    master(); time.sleep(0.5)
    for i in (1, 2, 3): vol(i)
    if not wait(whole, 60): sys.exit('the volume does not start')
    p = primary(); rest = [i for i in (1, 2, 3) if i != p]; h = host(p); h.q[0].write(0, b'A' * 4096, fua=True); h.close(); say('r%d is the primary, A written with FUA; peers %s' % (p, peers(p)))
    L = links[p]; kill('s%d' % p); L.watch = True; vol(p)
    if not L.held.wait(40): sys.exit('no second line for the new process: %s' % st(p))
    kill('m'); [setattr(links[i], 'cut', cut) or links[i].drop() for i in rest]; L.drop(); master(); t = time.time()
    n = wait(lambda: primary() == p, 30); say('blockmaster started again: r%d is %s after %.1f s, peers %s' % (p, st(p), time.time() - t, peers(p)))
    ack = False; last = None; end = time.time() + 10
    while time.time() < end and not ack:
        try: h = host(p); h.q[0].write(0, b'B' * 4096, fua=True); ack = True
        except (Err, Gone) as e: last = e; time.sleep(0.3)
    say('B with FUA: %s; peers %s' % ('ACKNOWLEDGED %.1f s after the start of blockmaster' % (time.time() - t) if ack else 'not acknowledged (%s)' % last, peers(p)))
    time.sleep(float(KW.get('alone', 3))); say('%.0f s later: peers %s' % (float(KW.get('alone', 3)), peers(p)))
    if KW.get('back'):   # the others return while the primary lives: how long until it takes a durable write?
        for i in rest: links[i].cut = False
        t = time.time(); ok = False
        while time.time() < t + 60 and not ok:
            try: h = host(p); h.q[0].write(0, b'C' * 4096, fua=True); ok = True
            except (Err, Gone, OSError) as e: last = e; time.sleep(0.1)
        say('RESULT: B alone %s; the others are back: a durable write %s' % ('was acknowledged' if ack else 'was not acknowledged', 'after %.1f s' % (time.time() - t) if ok else 'is not acknowledged in 60 s (%s)' % last)); raise SystemExit
    kill('s%d' % p)
    for i in rest: links[i].cut = False
    t = time.time(); m = wait(lambda: primary() in rest and primary(), 60)
    if not m: say('RESULT: B %s; r%d is gone for good, no primary in 60 s' % ('was acknowledged' if ack else 'was not acknowledged', p))
    else:
        d = None
        for _ in range(100):
            try: h = host(m); d = h.q[0].read(0, 1); break  # h stays, see lone.py
            except (Err, Gone) as e: last = e; time.sleep(0.2)
        say('RESULT: B %s; r%d is gone for good, r%d is the primary after %.1f s and reads %r%s' % ('was acknowledged' if ack else 'was not acknowledged', p, m, time.time() - t, d and d[:1], ': AN ACKNOWLEDGED WRITE IS LOST' if ack and d and d[:1] != b'B' else ''))
finally:
    for n in list(pr): kill(n)
    if KW.get('logs'):
        for f in ('m', 's1', 's2', 's3'): shutil.copy('%s/%s.log' % (D, f), os.path.expanduser('~/.cache/gotmp/swblock/runs/agents/durable/out/lone2-%s-%s.txt' % (f, KW['logs'])))
    shutil.rmtree(D, ignore_errors=True)
