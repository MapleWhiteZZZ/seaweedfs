#!/bin/bash
# syncs.sh <rounds> <versions, comma> <arguments of ioq.py>: dbio.sh, and after each line the fsyncs of each process per commit and what the disk did.
python3 - <<'P'
s = open('swbci/ioq.py').read()
a = "r = cold(c, p, what, qd) if what in ('cold', 'seq') else run(c, what, qd); print("
assert a in s
s = s.replace(a, "a0 = mark(); r = cold(c, p, what, qd) if what in ('cold', 'seq') else run(c, what, qd); r += tell(a0, p, r); print(")
s = s.replace("prof = kw1.get('prof') == '1'", '''
import re, subprocess
EV = ['fdatasync', 'fsync', 'sync_file_range']; T = '/sys/kernel/tracing/events/syscalls/sys_enter_%s/trigger'
def root(c): return subprocess.run(['sudo', 'sh', '-c', c], capture_output=True, text=True).stdout
def disk():
    o = [0] * 5
    for l in open('/proc/diskstats'):
        f = l.split()
        if re.fullmatch(r'sd[a-z]+|nvme\\d+n\\d+|vd[a-z]+', f[2]): o = [x + int(y) for x, y in zip(o, (f[7], f[9], f[10], f[18], f[19]))]
    return o
def mark():
    for e in EV: root("echo '!hist:keys=common_pid' > %s; echo 'hist:keys=common_pid' > %s" % (T % e, T % e))
    return disk()
def tell(a, p, r):
    z = [y - x for x, y in zip(a, disk())]; n = float(re.search(r'(\\d+)/s', r).group(1)) * secs; o = []
    who = {t: i for i in ids for t in map(int, os.listdir('/proc/%d/task' % pr['s%d' % i].pid))}
    for e in EV:
        k = dict.fromkeys(ids, 0)
        for t, h in re.findall(r'common_pid:\\s*(\\d+) \\} hitcount:\\s*(\\d+)', root('cat ' + (T % e).replace('trigger', 'hist'))):
            if int(t) in who: k[who[int(t)]] += int(h)
        if sum(k.values()): o.append('%s per commit: primary %.3f, replicas %s' % (e, k[p] / n, ' '.join('%.3f' % (k[i] / n) for i in ids if i != p)))
    return ' || ' + '; '.join(o) + ' || disk: %.0f writes/s of %.1f KiB, %.2f ms each, %.0f flushes/s, %.2f ms each' % (z[0] / secs, z[1] / 2 / max(z[0], 1), z[2] / max(z[0], 1), z[3] / secs, z[4] / max(z[3], 1))
prof = kw1.get('prof') == '1\'''', 1)
open('swbci/ioq.py', 'w').write(s)
P
python3 -m py_compile swbci/ioq.py || exit 1
sudo ls /sys/kernel/tracing/events/syscalls/sys_enter_fdatasync/ | tr '\n' ' '
exec bash swbci/dbio.sh "$@"
