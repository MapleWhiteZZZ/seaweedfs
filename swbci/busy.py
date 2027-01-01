#!/usr/bin/env python3
"""busy.py <bin dir> <m01verify> [mib=512] [fill=0.25] [rate=40] [secs=60] [window=8s]: a rebuild while the guest writes. User space only.
Three replicas (sync-quorum) of one volume, the first <fill> of it written. A supporting replica gets a SIGKILL, loses its directory and starts with an empty one,
while the guest writes random 32 KiB pieces, <rate> MB a second, with a flush every 4 MiB. Prints how long it took until all three were healthy, how much the guest
wrote until then, how often the primary began a rebuild, and what the replica said when one failed. After <secs> s the guest stops; prints whether they get healthy then.
At the end each store is read offline and compared with what the guest wrote."""
import os, sys
S = os.path.dirname(os.path.abspath(__file__)); src0 = open(S + '/awayback.py').read()
for k, v in (('mib', '512'), ('fill', '0.25')):
    if not any(a.startswith(k + '=') for a in sys.argv): sys.argv.append('%s=%s' % (k, v))
exec(src0[:src0.index('def some(used):')])
import collections, threading
rate, secs = float(kw0.get('rate', 40)), float(kw0.get('secs', 60)); name = os.path.basename(B)
log = lambda i, at=0: open('%s/s%d.log' % (D, i), errors='replace').read()[at:]
stop, wrote, slow, fail = threading.Event(), [0], [0.0], []
def guest():
    t0 = time.time()
    try:
        while not stop.is_set():
            t = time.time(); put(h, [x * 8 for x in rnd.sample(range(N // 8), 128)], 16, 8); slow[0] = max(slow[0], time.time() - t)
            wrote[0] += 128 * 32768
            time.sleep(max(0, t0 + wrote[0] / (rate * 1e6) - time.time()))
    except BaseException as x: fail.append(repr(x))
try:
    master(); time.sleep(0.5)
    for i in ids: vol(i)
    if not wait(ok, 60): sys.exit('the volume does not start %s %s' % (role(), D))
    p = role()[1]; h = host(p); put(h, range(0, int(N * fill) // 8 * 8, 8), 32, 8)
    if not wait(ok, 60): sys.exit('not healthy after the fill %s' % D)
    r = [i for i in ids if i != p][0]; time.sleep(2)
    th = threading.Thread(target=guest, daemon=True); th.start(); time.sleep(2); w0, s0, slow[0] = wrote[0], slow[0], 0.0
    print('%-9s the guest writes %.0f MB/s, the slowest 4 MiB with its flush %.2f s' % (name, w0 / 2e6, s0), flush=True)
    kill('s%d' % r); shutil.rmtree('%s/s%d' % (D, r)); gone = wait(lambda: not ok(), 30); at = len(log(p)); w0 = wrote[0]; slow[0] = 0.0; t = time.time(); vol(r); at2 = 0
    if not gone: sys.exit('the primary does not see that the replica is gone %s' % D)
    done = wait(ok, secs); t1 = time.time() - t; w1 = wrote[0] - w0
    disk = int(re.search(r'^write_bytes: (\d+)', open('/proc/%d/io' % pr['s%d' % r].pid).read(), re.M)[1])
    starts = len(re.findall(r'executor: rebuild start', log(p, at)))
    why = collections.Counter(re.sub(r'(lba|lsn)=\d+|\d{4,}', r'\1=N', x)[:200] for x in re.findall(r'(?:recovery|replica|dual-lane|session)[^\n]*(?:no WAL space|WAL region full|recycled)[^\n]*', log(r, at2) + log(p, at)))
    print('%-9s busy: %s after %.1f s; the guest wrote %.0f MiB meanwhile (slowest 4 MiB with its flush %.2f s); %d rebuilds began; the replica wrote %.0f MiB to its disk; %s' % (name, 'all healthy' if done else 'NOT healthy', t1, w1 / 1048576, slow[0], starts, disk / 1048576, why.most_common(2)), flush=True)
    if done: time.sleep(5); print('%-9s 5 s later: %s, with the guest writing' % (name, 'all healthy' if ok() else 'NOT healthy'), flush=True)
    stop.set(); th.join(60); t = time.time(); late = wait(ok, 60)
    print('%-9s the guest stops%s: %s' % (name, ' (%s)' % fail if fail else '', 'all healthy after %.1f s more' % (time.time() - t) if late else 'NOT healthy after 60 s more'), flush=True)
    for i in ids: pr['s%d' % i].send_signal(signal.SIGTERM)
    for i in ids: pr.pop('s%d' % i).wait(30)
    step = 16384; res = {i: 'equal' for i in ids}
    for a in range(0, N, step):
        with open(D + '/want', 'wb') as f:
            for b in range(a, min(N, a + step)): f.write(blk(b, model[b]) if model[b] else b'\0' * 4096)
        for i in ids:
            x = subprocess.run([VER, '--walstore', '%s/s%d/store/v1.bin' % (D, i), '--lba-start', str(a), '--lba-count', str(min(N, a + step) - a), '--expected-file', D + '/want'], capture_output=True, text=True)
            if x.returncode: res[i] = 'DIFFERENT at %d+: %s' % (a, (x.stdout + x.stderr).strip()[-300:])
    print('%-9s offline: %s; refused commands %s' % (name, '; '.join('r%d %s' % x for x in res.items()), {hex(a): b for a, b in sorted(errs.items())}))
    if not done: sys.exit(3)
finally:
    for x in list(pr): kill(x)
    print('   ' + D)
    for i in ids: shutil.rmtree('%s/s%d' % (D, i), ignore_errors=True)
    if os.path.exists(D + '/want'): os.unlink(D + '/want')
