#!/usr/bin/env python3
"""cmpbox.py <bin dir> <order> [GiB] [seconds]: see cmpbox.sh. Prints one line RESULT {json} for each system and load."""
import json, os, subprocess, sys, time, uuid
src = open(os.path.dirname(os.path.abspath(__file__)) + '/kern.py').read(); a = sys.argv
exec(src[:src.index('WRITER = ')])
B, order = a[1], a[2].split(','); HOME = os.getcwd(); G = int(a[3]) if len(a) > 3 else 6; S = int(a[4]) if len(a) > 4 else 40
MEM, base = 4 << 30, '/mnt/cmp' if os.stat('/mnt').st_dev != os.stat('/').st_dev else '/var/cmp'
os.makedirs(base, exist_ok=True)
CG = '/sys/fs/cgroup/store'
sh('echo "+memory +cpu" > /sys/fs/cgroup/cgroup.subtree_control; mkdir -p %s; echo %d > %s/memory.max' % (CG, MEM, CG))
def usec(cg): return int(open(cg + '/cpu.stat').readline().split()[1])

LOADS = [('fill 1M q8', '--rw=write --bs=1M --iodepth=8 --size=%dG' % G, False),
         ('read 4k random q16', '--rw=randread --bs=4k --iodepth=16', True), ('read 4k random q1', '--rw=randread --bs=4k --iodepth=1', True),
         ('write 4k random q1 fsync', '--rw=randwrite --bs=4k --iodepth=1 --fsync=1', True), ('write 4k random q16', '--rw=randwrite --bs=4k --iodepth=16', True),
         ('mix 70/30 4k q16', '--rw=randrw --rwmixread=70 --bs=4k --iodepth=16', True), ('read 1M q8', '--rw=read --bs=1M --iodepth=8', True), ('write 1M q8', '--rw=write --bs=1M --iodepth=8', True)]
# "rate": every version gets the same number of operations per second, less than the slowest one can do, so that the latencies compare
RATE, PLAIN = 'rate' in a[5:], 'plain' in a[5:] # plain: no write-through and no portal, the initiator logs in to the primary
if RATE: LOADS = LOADS[:1] + [(n + ' at a fixed rate', o + ('' if 'numjobs' in o else ' --rate_process=poisson') + ' --rate_iops=' + r, True) for n, o, r in (
    ('read 4k random q16, 3500/s', '--rw=randread --bs=4k --iodepth=16', '3500'), ('write 4k random q16, 900/s', '--rw=randwrite --bs=4k --iodepth=16', '900'),
    ('mix 70/30 4k q16, 1200+514/s', '--rw=randrw --rwmixread=70 --bs=4k --iodepth=16', '1200,514'), ('read 1M q8, 500/s', '--rw=read --bs=1M --iodepth=8', '500'),
    ('commit: 8 writers, 880/s', '--rw=randwrite --bs=4k --iodepth=1 --fsync=1 --numjobs=8', '110'), ('commit: 32 writers, 864/s', '--rw=randwrite --bs=4k --iodepth=1 --fsync=1 --numjobs=32', '27'))]
if 'why' in a[5:]: # big reads of a cold volume once over, the same in a loop, and random writes at the limit and below it
    one = ' --size=%dG' % G; LOADS = [LOADS[0], ('one pass: read 1M q8', '--rw=read --bs=1M --iodepth=8' + one, False), ('one pass: read 1M q1', '--rw=read --bs=1M --iodepth=1' + one, False), ('one pass: read 128k q8', '--rw=read --bs=128k --iodepth=8' + one, False),
        ('loop: read 1M q8', '--rw=read --bs=1M --iodepth=8', True), ('random read 16k q8', '--rw=randread --bs=16k --iodepth=8', True), ('write 4k random q16', '--rw=randwrite --bs=4k --iodepth=16', True),
        ('write 4k random q16, 2000/s', '--rw=randwrite --bs=4k --iodepth=16 --rate_process=poisson --rate_iops=2000', True), ('mix 70/30 4k q16, 2800+1200/s', '--rw=randrw --rwmixread=70 --bs=4k --iodepth=16 --rate_process=poisson --rate_iops=2800,1200', True)]
if 'tail' in a[5:]: # the same number of operations per second for every system, below what the slowest can do
    w, m = '--bs=4k --iodepth=16 --rate_process=poisson --rw=randwrite --rate_iops=%d', '--bs=4k --iodepth=16 --rate_process=poisson --rw=randrw --rwmixread=70 --rate_iops=%d,%d'
    LOADS = [LOADS[0]] + [('write 4k random, %d/s' % n, w % n, True) for n in (500, 1000, 2000)] + [('mix 70/30 4k, %d+%d/s' % n, m % n, True) for n in ((700, 300), (1400, 600), (2800, 1200))] + [('write 4k + fsync, 400/s', '--bs=4k --iodepth=1 --fsync=1 --rw=randwrite --rate_iops=400', True)]
def disk_mb():
    "MB read and written on the disk that holds the stores, as the kernel counts them"
    st = os.stat(base).st_dev; f = open('/sys/dev/block/%d:%d/stat' % (os.major(st), os.minor(st))).read().split(); return int(f[2]) * 512 / 1e6, int(f[6]) * 512 / 1e6
def fio(name, target, cg, loads=LOADS):
    for what, args, timed in loads:
        if timed: args += ' --time_based --runtime=%d --ramp_time=5 --size=%dG' % (S, G)
        sh('sync; echo 3 > /proc/sys/vm/drop_caches'); u, t = cg and usec(cg), time.time(); m = disk_mb()
        r = subprocess.run('fio --name=x --randrepeat=0 --norandommap --group_reporting --output-format=json %s %s' % (target, args), shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
        if r.returncode: say(name, what, 'FAILED', r.stderr[-400:], r.stdout[-300:]); continue
        j = json.loads(r.stdout[r.stdout.index('{'):])['jobs'][0]; secs = time.time() - t; o = {'system': name, 'load': what, 'cpu_cores': cg and round((usec(cg) - u) / 1e6 / secs, 2), 'disk_read_MB': round(disk_mb()[0] - m[0]), 'disk_written_MB': round(disk_mb()[1] - m[1])}
        for d in ('read', 'write'):
            x = j[d]
            if x['total_ios']:
                p = x['clat_ns'].get('percentile') or {}; o[d] = {'iops': round(x['iops']), 'MBps': round(x['bw_bytes'] / 1e6, 1), 'p50ms': round(p.get('50.000000', 0) / 1e6, 2), 'p99ms': round(p.get('99.000000', 0) / 1e6, 2), 'p999ms': round(p.get('99.900000', 0) / 1e6, 2), 'maxms': round(x['clat_ns']['max'] / 1e6)}
        if j.get('sync', {}).get('total_ios'): p = j['sync']['lat_ns'].get('percentile') or {}; o['fsync_p50ms'] = round(p.get('50.000000', 0) / 1e6, 2)
        say('RESULT ' + json.dumps(o)); time.sleep(5)
AIO = '--ioengine=libaio --direct=1 --filename='

def stall(v, ver):
    "fills the volume and looks at it every 5 s; when nothing goes on for 40 s it keeps what every process says, and their stacks"
    d, o = disk(), os.environ['OUT'] + '/' + ver; os.makedirs(o, exist_ok=True)
    w = subprocess.Popen('fio --name=x --rw=write --bs=1M --iodepth=8 --size=%dG %s > %s/fio.txt 2>&1' % (G, AIO + os.path.realpath(DEV), o), shell=True)
    last, since, t, out = -1, time.time(), time.time(), ''
    def look(): return {i: {q: v.get(i, '/status%s?volume=v1' % q) for q in ('', '/peers', '/durable', '/recovery')} for i in v.ids}
    while w.poll() is None and time.time() - t < 420:
        time.sleep(5); n = int(open('/sys/block/%s/stat' % d).read().split()[6]) >> 11
        x = look(); say(ver, 'written', n, 'MiB;', '; '.join('s%d %s %s peers %s' % (i, (y[''] or {}).get('AuthorityRole'), (y[''] or {}).get('Healthy'), [(z.get('ReplicaID'), z.get('State')) for z in (y['/peers'] or {}).get('Peers') or []]) for i, y in x.items()))
        if n != last: last, since = n, time.time()
        elif time.time() - since > 40: out = 'STALLED at %d MiB' % n; break
    say('RESULT', ver, out or 'filled, rc %s, %.0f s' % (w.poll(), time.time() - t))
    if out:
        for i in range(3): json.dump(look(), open('%s/status%d.json' % (o, i), 'w'), indent=1); time.sleep(5)
        for n, p in v.pr.items(): p.send_signal(signal.SIGQUIT)
        time.sleep(3)
    for n in v.pr: sh('cp %s/%s.log %s/%s.log; gzip -f %s/%s.log' % (v.d, n, o, n, o, n), ok=False)
    sh('dmesg -T | tail -60 > %s/dmesg.txt' % o, ok=False)
    for q in list(v.pr): v.kill(q)
    w.kill(); sh('pkill -9 fio', ok=False); iscsi(node() + ' --logout', ok=False)

def swb(ver='head'):
    real = subprocess.Popen
    class In(Vol):
        n = G * 262144
        def spawn(self, name, args):
            if PLAIN: args = [x for i, x in enumerate(args) if x not in ('--write-through', '--iscsi-portal-listen') and args[i - 1] != '--iscsi-portal-listen']
            self.pr[name] = real(args, stdout=open('%s/%s.log' % (self.d, name), 'ab'), stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, cwd=self.d, preexec_fn=lambda: open(CG + '/cgroup.procs', 'w').write(str(os.getpid())))
    bins = HOME + '/bin-' + ver; os.chdir(base); v = In(bins)
    try:
        v.master(); time.sleep(1)
        for i in v.ids: v.vol(i)
        if not wait(v.whole, 90): raise SystemExit('the volume does not start')
        if PLAIN:
            global PORTAL, DEV
            p = v.whole(); PORTAL = v.at(p, 3); DEV = '/dev/disk/by-path/ip-%s-iscsi-%s-lun-0' % (PORTAL, IQN)
        record(); login(); say('seaweed-block: primary s%d, %s' % (v.role()[1], DEV))
        if 'stall' in a[5:]: return stall(v, ver)
        fio('seaweed-block ' + ver, AIO + os.path.realpath(DEV), CG)
        say('on disk', sh('du -sm %s/s1 %s/s2 %s/s3 | cut -f1' % ((v.d,) * 3)).split(), 'memory peak', int(open(CG + '/memory.peak').read()) >> 20, 'peers still whole:', v.whole() is not None)
        iscsi(node() + ' --logout', ok=False)
    finally:
        for n in list(v.pr): v.kill(n)
        for n in ('m', 's1', 's2', 's3'): sh('tail -c 200000 %s/%s.log > %s/%s.log' % (v.d, n, os.environ['OUT'], n), ok=False)
        shutil.rmtree(v.d, ignore_errors=True)

def ceph():
    d = base + '/ceph'; sh('rm -rf %s; mkdir -p %s/run %s/log /etc/ceph' % (d, d, d)); fsid = str(uuid.uuid4())
    open('/etc/ceph/ceph.conf', 'w').write("""[global]
fsid = %s
mon host = [v2:127.0.0.1:3300,v1:127.0.0.1:6789]
public addr = 127.0.0.1
cluster addr = 127.0.0.1
auth cluster required = none
auth service required = none
auth client required = none
osd pool default size = 3
osd pool default min size = 2
osd crush chooseleaf type = 0
osd objectstore = bluestore
bluestore block size = %d
osd memory target = 1073741824
mon data = /data/mon.$id
osd data = /data/osd.$id
mon data avail warn = 1
mon data avail crit = 1
[client]
rbd cache = false
""" % (fsid, (G * 2 + 4) << 30))
    c = sh('docker run -d --name ceph --net=host --privileged --memory=%d -v %s:/data -v /etc/ceph:/etc/ceph -v /dev:/dev -v /sys:/sys --entrypoint sleep quay.io/ceph/ceph:v19.2.3 infinity' % (MEM, d))
    cg = '/sys/fs/cgroup/system.slice/docker-%s.scope' % c; ex = lambda x, ok=True: sh("docker exec ceph bash -c '%s'" % x, ok)
    try:
        ex('monmaptool --create --clobber --addv a [v2:127.0.0.1:3300,v1:127.0.0.1:6789] --fsid %s /data/monmap && ceph-mon --mkfs -i a --monmap /data/monmap' % fsid); sh('docker exec -d ceph bash -c "ceph-mon -i a -f > /data/log/mon.out 2>&1"')
        if not wait(lambda: 'ok' in ex('timeout 5 ceph -s > /dev/null 2>&1 && echo ok', False), 60, 1): raise SystemExit('no mon: ' + sh('tail -5 %s/log/*' % d, False))
        for i in range(3):
            u = str(uuid.uuid4()); ex('mkdir -p /data/osd.%d && ceph osd new %s > /dev/null && ceph-osd -i %d --mkfs --osd-uuid %s > /data/log/mkfs.%d 2>&1' % (i, u, i, u, i)); sh('docker exec -d ceph bash -c "ceph-osd -i %d -f > /data/log/osd.%d.out 2>&1"' % (i, i))
        if not wait(lambda: '3 up' in ex('timeout 5 ceph osd stat', False), 60, 1): raise SystemExit('no OSDs: ' + ex('ceph osd stat; tail -5 /data/log/*.out', False))
        for i in range(3): ex('ceph osd crush add osd.%d 1.0 root=default host=h > /dev/null 2>&1 || true' % i)
        ex('ceph osd pool create rbd 32 32 && ceph osd pool set rbd size 3 && ceph osd pool application enable rbd rbd; rbd create --size %dG --image-feature layering,exclusive-lock img' % G)
        say('ceph:', ' '.join(ex('ceph -s', False).split())[:900]); dev = ex('rbd map img').split()[-1]; say('mapped', dev)
        fio('ceph krbd', AIO + dev, cg); ex('rbd unmap ' + dev)
        fio('ceph librbd', '--ioengine=rbd --clientname=admin --pool=rbd --rbdname=img', cg, [x for x in LOADS if x[2]])
        say('on disk', sh('du -sm %s/osd.* | cut -f1' % d, ok=False).split())
    finally:
        sh('docker rm -f ceph', ok=False); sh('rm -rf ' + d, ok=False)

f = base + '/raw'; sh('fio --name=x --filename=%s --rw=write --bs=1M --iodepth=8 --ioengine=libaio --direct=1 --size=4G' % f); g, G = G, 4
if 'ceph' in order: fio('the disk alone', AIO + f, None, [x for x in LOADS if x[0].startswith(('write', 'read'))])
elif not RATE and 'why' not in a[5:] and 'tail' not in a[5:]: LOADS += [('commit: %d writers 4k, each write + fsync' % n, '--rw=randwrite --bs=4k --iodepth=1 --fsync=1 --numjobs=%d' % n, True) for n in (4, 8, 32)]
os.remove(f); G = g
for s in order:
    time.sleep(10)
    try: ceph() if s == 'ceph' else swb(*s.split(':')[1:])
    except SystemExit as e: say(s, 'FAILED', e)
say('done')
