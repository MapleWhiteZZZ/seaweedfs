#!/usr/bin/env python3
"""sg.py <bin dir> <space|rebuild>: real processes, three replicas (sync-quorum) of a volume of 512 MiB on 127.0.0.1. User space only.
space: what /metrics of the primary says of the log and the disk, beside what the file system says of the same files.
rebuild: one replica starts again with an empty disk; what the primary says of it until it is healthy."""
import os, shutil, sys, time, threading
T = os.path.expanduser('~/.cache/gotmp/swblock/tools')
sgcase = sys.argv[2]  # live.py sets 'case'
src = open(T + '/live.py').read(); src = src[:src.index('\ntry:')]
sys.argv = [sys.argv[0], sys.argv[1], 'rebuild=1']; exec(src)
MiB = 1 << 20
def put(q, first, mib):  # mib MiB from block `first`, 32 KiB a command (the most that the target takes), data that takes space
    for k in range(mib * 32): q.write(first + k * 8, os.urandom(32768), inline=False)
def state(A, x):
    code, text, _ = scrape(A); s = series(text); r = 'volume="v1",replica="r%d"' % x
    return (s.get('swblock_replica_rebuild_sent_bytes{%s}' % r), s.get('swblock_replica_rebuild_size_bytes{%s}' % r),
            ''.join(n for n in ('healthy', 'degraded', 'catching_up', 'needs_rebuild') if s.get('swblock_replica_state{%s,state="%s"}' % (r, n)) == 1))
bad = []
try:
    master(); time.sleep(0.5)
    for i in ids: vol(i)
    if not wait(whole, 60): sys.exit('the volume does not start %s' % D)
    p = primary(); others = [i for i in ids if i != p]; A = P(p, 2); h = guest(p); q = h.q[0]
    store = '%s/s%d/store' % (D, p)
    if sgcase == 'space':
        def look(title):
            code, text, _ = scrape(A); s = series(text); L = 'volume="v1",server="s%d"' % p
            free, size, grow = (s['swblock_disk_%s_bytes{%s}' % (k, L)] for k in ('free', 'size', 'growth'))
            used, wsize = (s['swblock_wal_%s_bytes{volume="v1"}' % k] for k in ('used', 'size'))
            v = os.statvfs(store); f = os.stat(store + '/v1.bin'); alloc = f.st_blocks * 512
            rule = max(SIZE * 4096 - max(alloc - 64 * MiB, 0), 0)
            print('-- %s' % title)
            print('   free   metric %d statvfs %d difference %d' % (free, v.f_bavail * v.f_frsize, free - v.f_bavail * v.f_frsize))
            print('   size   metric %d statvfs %d' % (size, v.f_blocks * v.f_frsize))
            print('   growth metric %d, from the file %d (file of %d bytes, %d allocated)' % (grow, rule, f.st_size, alloc))
            print('   log    used %d (%.2f MiB) of %d' % (used, used / MiB, wsize))
            if size != v.f_blocks * v.f_frsize or abs(free - v.f_bavail * v.f_frsize) > 16 * MiB or grow != rule or wsize != 64 * MiB: bad.append(title)
        look('the volume is new')
        peak = [0.0]; stop = threading.Event()
        def watch():
            while not stop.is_set():
                peak[0] = max(peak[0], series(scrape(A)[1]).get('swblock_wal_used_bytes{volume="v1"}', 0)); time.sleep(0.01)
        th = threading.Thread(target=watch); th.start()
        put(q, 0, 256); q.flush(); stop.set(); th.join(); time.sleep(3)
        print('-- largest log use seen while 256 MiB were written: %.2f MiB' % (peak[0] / MiB))
        look('256 MiB are written and flushed, 3 s idle')
        x = others[0]; kill('s%d' % x); time.sleep(0.3)
        put(q, 0, 16); q.flush(); time.sleep(3); look('r%d is away, 16 MiB written again, 3 s idle' % x)
        vol(x); wait(whole, 90); time.sleep(3); look('r%d is back, 3 s idle' % x)
    else:
        put(q, 0, 256); q.flush(); time.sleep(2)
        x = others[0]; kill('s%d' % x); time.sleep(0.3); put(q, 0, 8); q.flush()
        shutil.rmtree('%s/s%d/store' % (D, x)); vol(x); t0 = time.time(); seen = []; had = False
        while time.time() - t0 < 150:
            now = state(A, x)
            if not seen or now != seen[-1][1]: seen.append((time.time() - t0, now))
            had = had or now[1] is not None
            if now[2] == 'healthy' and now[1] is None and (had or time.time() - t0 > 30): break
            time.sleep(0.01)
        print('-- r%d starts with an empty disk; what the primary says of it (seconds, bytes sent, bytes in all, state):' % x)
        for t, n in seen: print('   %7.2f %s %s %s' % ((t,) + n))
        time.sleep(1); code, text, _ = scrape(A); s = series(text)
        left = [k for k in s if 'replica_rebuild_' in k]
        print('-- after it: state %s, series of a rebuild: %d' % (state(A, x)[2], len(left)))
        sent = [n[0] for _, n in seen if n[0] is not None]
        if sent:
            print('-- rebuild: %d values of sent, first %d, last %d, size %d, never less than before: %s' % (len(sent), sent[0], sent[-1], max(n[1] or 0 for _, n in seen), sent == sorted(sent)))
        else:
            print('-- rebuild: no value of sent was seen')
        if left or not sent or sent != sorted(sent) or state(A, x)[2] != 'healthy': bad.append('rebuild')
finally:
    for n in list(pr): kill(n)
    print(D)
    if sys.exc_info()[0] is None or bad:
        print('FAILED: %s' % bad if bad else 'all as expected')
sys.exit(1 if bad else 0)
