#!/usr/bin/env python3
"""hung.py <bin dir> <m01verify> <mute bin dir> [mib=512] [fill=0.25] [rate=15] [secs=90] [after=8192] [idle=0] [window=8s]: a replica that hangs in the middle of its rebuild. User space only.
Three replicas (sync-quorum) of one volume, the first <fill> of it written. A supporting replica gets a SIGKILL, loses its directory and starts with an empty one, with the blockvolume of
<mute bin dir>: after <after> blocks of the rebuild that process answers nothing any more (mute.sh; its connections stay open). The guest writes random 32 KiB pieces, <rate> MB a second,
with a flush every 4 MiB; with idle=<s> it begins that long after the replica went mute. Prints how much it wrote in each 10 s, its longest 4 MiB, what was refused, and when the primary ended the rebuild. After <secs> s the hung process
gets a SIGKILL and starts again with the normal program; prints how long until the guest writes on, and until all are healthy. At the end each store is read offline and compared."""
import os, sys
S = os.path.dirname(os.path.abspath(__file__)); src0 = open(S + '/awayback.py').read()
MUTE = os.path.abspath(sys.argv.pop(3))
for k, v in (('mib', '512'), ('fill', '0.25')):
    if not any(a.startswith(k + '=') for a in sys.argv): sys.argv.append('%s=%s' % (k, v))
exec(src0[:src0.index('def some(used):')])
import threading
rate, secs, after = float(kw0.get('rate', 15)), float(kw0.get('secs', 90)), kw0.get('after', '8192'); name = os.path.basename(B)
log = lambda i, at=0: open('%s/s%d.log' % (D, i), errors='replace').read()[at:]
stop, done4, fail = threading.Event(), [], []          # done4: (when it ended, how long it took) of each 4 MiB
began4 = [0.0]
def guest():
    t0 = time.time(); k = 0
    try:
        while not stop.is_set():
            began4[0] = t = time.time(); put(h, [x * 8 for x in rnd.sample(range(N // 8), 128)], 16, 8); e = time.time(); done4.append((e, e - t)); k += 1
            time.sleep(max(0, t0 + k * 4.194304 / rate - time.time()))
            if time.time() - (t0 + k * 4.194304 / rate) > 1: t0 = time.time() - k * 4.194304 / rate   # what it could not write it does not catch up
    except BaseException as x: fail.append(repr(x))
try:
    master(); time.sleep(0.5)
    for i in ids: vol(i)
    if not wait(ok, 60): sys.exit('the volume does not start %s %s' % (role(), D))
    p = role()[1]; h = Host((P(p, 3).split(':')[0], int(P(p, 3).split(':')[1])), 'nqn.2026-01.io.example:v1', timeout=90)
    put(h, range(0, int(N * fill) // 8 * 8, 8), 32, 8)
    if not wait(ok, 60): sys.exit('not healthy after the fill %s' % D)
    r = [i for i in ids if i != p][0]; time.sleep(2)
    idle = float(kw0.get('idle', 0)); th = threading.Thread(target=guest, daemon=True); e0 = dict(errs)
    if not idle: th.start(); time.sleep(5); e0 = dict(errs)
    kill('s%d' % r); shutil.rmtree('%s/s%d' % (D, r)); at = len(log(p))
    B0, B = B, MUTE; os.environ['SWB_MUTE_AFTER'] = after
    vol(r); B = B0; del os.environ['SWB_MUTE_AFTER']
    if not wait(lambda: 'swb-mute: nothing is answered' in log(r), 60): sys.exit('it did not go mute %s' % D)
    if idle: time.sleep(idle); began4[0] = time.time(); th.start()
    t = time.time(); end = t + secs
    while time.time() < end: time.sleep(0.5)
    now = time.time(); part = lambda a, b: 4 * sum(1 for e, d in done4 if a < e <= b)
    print('%-9s the replica hangs after %s blocks; MiB that the guest wrote in each 10 s from then on: %s' % (name, after, ' '.join('%d' % part(t + a, t + a + 10) for a in range(0, int(secs), 10))), flush=True)
    longest = max([d for e, d in done4 if e > t] + [now - began4[0]])
    print('%-9s its longest 4 MiB with the flush: %.1f s%s; refused: %s%s' % (name, longest, ' (still waiting)' if longest == now - began4[0] else '', {hex(a): b - e0.get(a, 0) for a, b in sorted(errs.items()) if b - e0.get(a, 0)}, '; the guest ended: %s' % fail if fail else ''), flush=True)
    x = log(p, at)
    print('%-9s the primary: %d rebuilds began; ends: %s; its peers: %s' % (name, len(re.findall(r'executor: rebuild start', x)), [m[:230] for m in re.findall(r'(\d\d:\d\d:\d\d[.\d]* [^\n]*sender goroutine exit[^\n]*)', x)][:3], peers(p)), flush=True)
    print('%-9s it hung at %s UTC' % (name, time.strftime('%T', time.gmtime(t))), flush=True)
    kill('s%d' % r); t = time.time(); n4 = len(done4); vol(r)
    went = wait(lambda: len(done4) > n4 + 1, 60); t1 = time.time() - t; healthy = wait(ok, 90)
    print('%-9s the hung process is killed and starts again: the guest writes on after %s; %s' % (name, '%.1f s' % t1 if went else 'more than 60 s', 'all healthy after %.1f s' % (time.time() - t) if healthy else 'NOT healthy after 90 s'), flush=True)
    stop.set(); th.join(60)
    for i in ids: pr['s%d' % i].send_signal(signal.SIGTERM)
    for i in ids: pr.pop('s%d' % i).wait(30)
    step = 16384; res = {i: 'equal' for i in ids}
    for a in range(0, N, step):
        with open(D + '/want', 'wb') as f:
            for b in range(a, min(N, a + step)): f.write(blk(b, model[b]) if model[b] else b'\0' * 4096)
        for i in ids:
            y = subprocess.run([VER, '--walstore', '%s/s%d/store/v1.bin' % (D, i), '--lba-start', str(a), '--lba-count', str(min(N, a + step) - a), '--expected-file', D + '/want'], capture_output=True, text=True)
            if y.returncode: res[i] = 'DIFFERENT at %d+: %s' % (a, (y.stdout + y.stderr).strip()[-300:])
    print('%-9s offline: %s' % (name, '; '.join('r%d %s' % x for x in res.items())))
    if longest > 30: sys.exit(3)
finally:
    for x in list(pr): kill(x)
    print('   ' + D)
    for i in ids: shutil.rmtree('%s/s%d' % (D, i), ignore_errors=True)
    if os.path.exists(D + '/want'): os.unlink(D + '/want')
