#!/usr/bin/env python3
"""halfway.py <bin dir> <m01verify> [case=one|both] [mib=512] [fill=0.5] [window=8s]: replicas that stop in the middle of their rebuild. User space only.
Three replicas (sync-quorum) of one volume, the first <fill> of it written.
  one    a supporting replica gets a SIGKILL, loses its directory and starts with an empty one, so it is rebuilt; once it has written a quarter
         of the volume it gets a SIGKILL, and starts again. When all are healthy the primary gets a SIGKILL, whoever takes over gets writes, and the former primary starts again
  both   both supporting replicas lose their directories; once each has written a quarter of the volume, all three get a SIGKILL, and start again. Then writes and a flush
Prints how long it took until all three were healthy, or that they were not after 90 s, and what the processes said about their stores.
At the end each store is read offline and compared with what the guest wrote."""
import os, sys
S = os.path.dirname(os.path.abspath(__file__)); src0 = open(S + '/awayback.py').read()
if not any(a.startswith('mib=') for a in sys.argv): sys.argv.append('mib=512')
exec(src0[:src0.index('def some(used):')])
def said(i, since=0):
    log = open('%s/s%d.log' % (D, i), errors='replace').read()[since:]
    return [x.strip()[:230] for x in log.splitlines() if re.search(r'durable recover|recovery faulted|rebuild did not complete', x)]
def cut(rs):
    """Rebuilds the replicas rs from nothing and kills them once each has a quarter of the volume."""
    for r in rs: kill('s%d' % r); shutil.rmtree('%s/s%d' % (D, r))
    time.sleep(0.5)
    if len(rs) == 1: more()
    t = time.time()
    for r in rs: vol(r)
    if not wait(lambda: all(wchar(r) > N * 4096 / 4 for r in rs), 60): sys.exit('no rebuild began %s' % D)
    if len(rs) == 2: kill('s%d' % p)
    for r in rs: kill('s%d' % r)
    print('%-9s %-4s killed %.2f s after the start of the rebuild, with %s MiB of %d in the files' % (os.path.basename(B), case1, time.time() - t, '/'.join('%.0f' % space(r) for r in rs), mib), flush=True)
def again(rs):
    at = {r: os.path.getsize('%s/s%d.log' % (D, r)) for r in rs}; t = time.time()
    for r in rs: vol(r)
    done = wait(ok, 90); x = role()[1]
    print('%-9s %-4s started again: %s; they said: %s' % (os.path.basename(B), case1, 'all healthy after %.2f s' % (time.time() - t) if done else 'NOT healthy after 90 s: primary r%d, its peers %s' % (x, peers(x) if x else '-'), {r: said(r, at[r]) for r in rs}), flush=True)
    if not done: sys.exit(3)
more = lambda: put(h, rnd.sample(range(used * CB), 500))
case1 = kw0.get('case', 'one')
try:
    master(); time.sleep(0.5)
    for i in ids: vol(i)
    if not wait(ok, 60): sys.exit('the volume does not start %s %s' % (role(), D))
    used = int(N * fill) // CB; p = role()[1]; h = host(p); put(h, range(0, used * CB, 8), 32, 8)
    if not wait(ok, 30): sys.exit('not healthy after the fill %s' % D)
    rs = [i for i in ids if i != p]; time.sleep(2)
    if case1 == 'one':
        cut(rs[:1]); more(); again(rs[:1]); time.sleep(float(kw0.get('rest', 10)))
        kill('s%d' % p); nxt = wait(lambda: role()[1], 90)
        if not nxt: sys.exit('no next primary in 90 s %s' % D)
        h = host(nxt); more(); vol(p); done = wait(ok, 90)
        print('%-9s %-4s r%d took over; the former primary is %s' % (os.path.basename(B), case1, nxt, 'healthy' if done else 'NOT healthy'), flush=True)
    else:
        cut(rs); again(ids); h = host(role()[1]); more()
    for i in ids: pr['s%d' % i].send_signal(signal.SIGTERM)
    for i in ids: pr.pop('s%d' % i).wait(30)
    step = 16384; res = {i: 'equal' for i in ids}
    for at in range(0, N, step):
        with open(D + '/want', 'wb') as f:
            for b in range(at, min(N, at + step)): f.write(blk(b, model[b]) if model[b] else b'\0' * 4096)
        for i in ids:
            x = subprocess.run([VER, '--walstore', '%s/s%d/store/v1.bin' % (D, i), '--lba-start', str(at), '--lba-count', str(min(N, at + step) - at), '--expected-file', D + '/want'], capture_output=True, text=True)
            if x.returncode: res[i] = 'DIFFERENT at %d+: %s' % (at, (x.stdout + x.stderr).strip()[-300:])
    print('%-9s %-4s offline: %s; refused commands %s' % (os.path.basename(B), case1, '; '.join('r%d %s' % x for x in res.items()), {hex(a): b for a, b in sorted(errs.items())}))
finally:
    for x in list(pr): kill(x)
    print('   ' + D)
    for i in ids: shutil.rmtree('%s/s%d' % (D, i), ignore_errors=True)
    if os.path.exists(D + '/want'): os.unlink(D + '/want')
