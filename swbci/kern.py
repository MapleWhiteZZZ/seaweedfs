#!/usr/bin/env python3
"""kern.py <bin dir> [case...]: a replicated volume behind the iSCSI login portal of blockmaster, used by the initiator of this machine's kernel. On a throw-away machine only.

One volume, three replicas, --write-through. The storage is in the network namespace "st" (this script too), the initiator in the one of the machine. Four programs write to
and read from the disk with O_DIRECT, while:
  two     a second host logs in to the same volume and both use it (what a live migration needs)
  crash   the primary's process is killed
  power   the primary's server loses its power: nothing answers and nothing is refused
  hang    the primary's process hangs for 40 s and goes on
  cut     no network between the host and the storage for 60 s, under load: when does the storage no longer count the host as connected?
  master  blockmaster is killed and starts again after 8 s
  lack    both other replicas are killed and start again after 25 s
  all     every process of the storage is killed and starts again after 20 s
  short   as lack, for 45 s, with a command timeout of 5 s: when does the kernel give up?
Every block is then compared with the last write that was acknowledged. After that:
  idle    cut, with nothing going on
  late    a program has a write on the way while its host has no network, and is killed: does the write arrive when the network is back? Once without and once with a logout before.
  mpath   (CentOS 7) multipathd started as the agent of ZStack does it: what becomes of replacement_timeout with one session, with two, and with our disks on the blacklist?
  rules   (after mpath) the same with the ways to keep multipathd off our disks, in /etc/multipath/conf.d, and the process of the primary is killed each time"""
import json, mmap, os, random, re, shutil, signal, struct, subprocess, sys, threading, time, urllib.request
VENDOR = open('/sys/class/dmi/id/sys_vendor').read().strip()
# Amazon EC2 is also the vendor of the workstation: only with what GitHub's image has, and nothing of ours (as in vm.sh)
GITHUBS = VENDOR in ('Microsoft Corporation', 'QEMU') or VENDOR == 'Amazon EC2' and os.path.isdir('/opt/hostedtoolcache') and os.environ.get('SUDO_USER') == 'runner' and not any(l.startswith('ec2') for l in open('/etc/passwd'))
if not GITHUBS or os.environ.get('GITHUB_ACTIONS') != 'true': sys.exit('refused: this uses the kernel of the machine that it runs on, and this one is of %r' % VENDOR)
IQN, USER, SECRET, NET = 'iqn.2026-01.io.example:v1', 'somebody', 'a-secret-of-16-or-more', '198.18.0.'
PORTAL = NET + '9:3259'
DEV = '/dev/disk/by-path/ip-%s-iscsi-%s-lun-0' % (PORTAL, IQN)
t00 = time.time()
def say(*a): print('%6.1f ' % (time.time() - t00), *a, flush=True)
def sh(c, ok=True):
    r = subprocess.run(['bash', '-c', c], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, universal_newlines=True)
    if ok and r.returncode: raise SystemExit('%s: rc=%d %s' % (c, r.returncode, r.stdout[-600:]))
    return r.stdout.strip()
def pread(fd, m, off): os.lseek(fd, off, 0); return os.readv(fd, [m])
def pwrite(fd, m, off): os.lseek(fd, off, 0); return os.writev(fd, [m])
def iscsi(a, ok=True): return sh('nsenter -t 1 -n iscsiadm ' + a, ok)
def wait(f, secs, step=0.1):
    end = time.time() + secs
    while time.time() < end:
        v = f()
        if v: return v
        time.sleep(step)
    return f()


class Vol:
    ids, n = (1, 2, 3), 64 * 256
    def __init__(self, b):
        self.b, self.d, self.pr = os.path.abspath(b), os.path.abspath('run'), {}
        shutil.rmtree(self.d, ignore_errors=True); os.makedirs(self.d)
        with open(self.d + '/spec.yaml', 'w') as f:
            f.write('nodes:\n' + ''.join('  - {server_id: s%d, data_addr: "%s", ctrl_addr: "%s"}\n' % (i, self.at(i, 0), self.at(i, 1)) for i in self.ids) +
                    'volumes:\n  - id: v1\n    size_bytes: %d\n    replication_factor: 3\n    placements:\n' % (self.n * 4096) + ''.join('      - {server_id: s%d, replica_id: r%d}\n' % (i, i) for i in self.ids))
    def at(self, i, k): return ('127.0.0.1:%d' if k == 2 else NET + str(i) + ':%d') % (9100 + i * 10 + k)
    def spawn(self, name, args): self.pr[name] = subprocess.Popen(args, stdout=open('%s/%s.log' % (self.d, name), 'ab'), stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, cwd=self.d)
    def kill(self, name):
        p = self.pr.pop(name, None)
        if p: p.kill(); p.wait()
    def master(self):
        self.spawn('m', [self.b + '/blockmaster', '--authority-store', self.d + '/m', '--lifecycle-store', self.d + '/l', '--listen', '127.0.0.1:9333', '--cluster-spec', self.d + '/spec.yaml', '--expected-slots-per-volume', '3',
                         '--lifecycle-product-loop-interval', '200ms', '--freshness-window', '8s', '--launcher-replication-ack', 'sync-quorum', '--iscsi-portal-listen', PORTAL])
    def vol(self, i):
        n = 's%d' % i
        for x in ('store', 'locks'): os.makedirs('%s/%s/%s' % (self.d, n, x), mode=0o700, exist_ok=True)
        self.spawn(n, [self.b + '/blockvolume', '--volume-lock-dir-test-only', '%s/%s/locks' % (self.d, n), '--master', '127.0.0.1:9333', '--server-id', n, '--volume-id', 'v1', '--replica-id', 'r%d' % i, '--data-addr', self.at(i, 0), '--ctrl-addr', self.at(i, 1),
                       '--status-addr', self.at(i, 2), '--durable-root', '%s/%s/store' % (self.d, n), '--durable-impl', 'walstore', '--durable-blocks', str(self.n), '--durable-blocksize', '4096', '--heartbeat-interval', '200ms', '--t1-readiness',
                       '--replication-ack', 'sync-quorum', '--recovery-mode', 'dual-lane', '--write-through', '--iscsi-listen', self.at(i, 3), '--iscsi-iqn', IQN, '--allow-external-iscsi-bind', '--iscsi-chap-username', USER, '--iscsi-chap-secret', SECRET])
    def get(self, i, path):
        try: return json.load(urllib.request.urlopen('http://%s%s' % (self.at(i, 2), path), timeout=2))
        except (OSError, ValueError): return None
    def role(self):
        best = (0, 0)
        for i in self.ids:
            s = self.get(i, '/status?volume=v1')
            if s and s.get('Healthy') and s.get('AuthorityRole') == 'primary': best = max(best, (s['Epoch'], i))
        return best
    def whole(self):
        p = self.role()[1]
        s = {x['ReplicaID']: x['State'] for x in (p and self.get(p, '/status/peers?volume=v1') or {}).get('Peers') or []}
        return p if len(s) == 2 and all(v == 'healthy' for v in s.values()) else None
    def guests(self): return (self.get(self.role()[1] or 1, '/status/guests?volume=v1') or {}).get('connected')
    def power(self, i, on):
        for x in ('INPUT -d', 'OUTPUT -s'): sh('iptables -%s %s %s%d -j DROP' % ('D' if on else 'I', x, NET, i))
    def link(self, on):
        for x in ('INPUT -i', 'OUTPUT -o'): sh('iptables -%s %s vst -j DROP' % ('D' if on else 'I', x))


class IO(threading.Thread):
    """Writes blocks of its own part of the disk one after another and reads every eighth back. acked: what the disk has to hold."""
    def __init__(self, lo, n, seed):
        super().__init__(daemon=True); self.fd = os.open(DEV, os.O_RDWR | os.O_DIRECT); self.lo, self.n, self.r = lo, n, random.Random(seed)
        self.acked, self.tried, self.errors, self.ops, self.seq, self.worst, self.stop, self.since = {}, {}, [], 0, 0, 0.0, False, None
        self.w, self.b = mmap.mmap(-1, 4096), mmap.mmap(-1, 4096)
    def read(self, b): pread(self.fd, self.b, b * 4096); return struct.unpack('<QQ', self.b[:16])
    def run(self):
        while not self.stop:
            b = self.lo + self.r.randrange(self.n); self.seq += 1; self.w[:] = struct.pack('<QQ', b, self.seq) * 256; self.tried[b] = self.seq; t = self.since = time.time()
            try:
                pwrite(self.fd, self.w, b * 4096); self.acked[b] = self.seq
                if self.seq % 8 == 0 and self.read(b) != (b, self.seq): self.errors.append('block %d reads %s after write %d' % (b, self.read(b), self.seq))
            except OSError as e: self.errors.append('%s after %.1f s' % (e, time.time() - t)); time.sleep(0.5)
            self.worst = max(self.worst, time.time() - t); self.since = None; self.ops += 1; time.sleep(0.002)
    def longest(self): t = self.since; return max(self.worst, time.time() - t if t else 0)
    def check(self):
        bad = 0
        for b, s in self.acked.items():
            got = self.read(b); bad += got[0] != b or not s <= got[1] <= self.tried[b]
        return len(self.acked), bad


def node(name=IQN, iface=''): return "-m node -T '%s' -p %s%s" % (name, PORTAL, iface and ' -I ' + iface)
def record(name=IQN, iface='', secret=SECRET):
    N = node(name, iface); iscsi(N + ' -o new')
    for k, x in (('session.auth.authmethod', 'CHAP'), ('session.auth.username', USER), ('session.auth.password', secret), ('session.timeo.replacement_timeout', '86400'), ('startup', 'manual')): iscsi("%s -o update -n node.%s -v '%s'" % (N, k, x))
def session():
    s = iscsi('-m session -P 1', ok=False); g = lambda n: [x.split(',')[0] for x in re.findall(n + r':\s*(\S+)', s)]
    return 'the session is at %s, configured is %s' % (g('Current Portal'), g('Persistent Portal'))
def tmo(): return 'replacement_timeout of the sessions %s, multipathd %s' % (sh('cat /sys/class/iscsi_session/session*/recovery_tmo', ok=False).split(), sh('systemctl is-active multipathd', ok=False))
def again(f, secs=90):
    """f(), and once more as long as the disk refuses"""
    end = time.time() + secs
    while True:
        try: return f()
        except OSError:
            if time.time() > end: raise
            time.sleep(0.5)
def disk(): return os.path.basename(os.path.realpath(DEV))
def login(): iscsi(node() + ' --login'); assert wait(lambda: os.path.exists(DEV), 30), sh('ls -l /dev/disk/by-path'); sh('echo 300 > /sys/block/%s/device/timeout' % disk())
def fresh():
    """Ends every session, and makes one with the initiator's own name. In CentOS 7 the record of a second interface replaces that of the first, so the records are made anew."""
    sh("for s in /sys/class/iscsi_session/session*; do nsenter -t 1 -n iscsiadm -m session -r ${s##*session} -u; done", ok=False)
    iscsi("-m node -T '%s' -o delete" % IQN, ok=False); time.sleep(1); record(); login()
def put(b, text, fd=None):
    f = os.open(DEV, os.O_RDWR | os.O_DIRECT) if fd is None else fd; m = mmap.mmap(-1, 4096); m[:] = text.ljust(4096, b'.'); pwrite(f, m, b * 4096)
    if fd is None: os.close(f)
def get(b):
    f = os.open(DEV, os.O_RDONLY | os.O_DIRECT); m = mmap.mmap(-1, 4096); pread(f, m, b * 4096); os.close(f); return bytes(m).rstrip(b'.').decode(errors='replace')


WRITER = "import mmap, os, sys; f = os.open(sys.argv[1], os.O_WRONLY | os.O_DIRECT); b = mmap.mmap(-1, 4096); b[:] = sys.argv[3].encode().ljust(4096, b'.'); print('open', flush=True); sys.stdin.readline(); os.lseek(f, int(sys.argv[2]) * 4096, 0); os.writev(f, [b])"
v = Vol(sys.argv[1]); cases = sys.argv[2:] or ['two', 'crash', 'power', 'hang', 'cut', 'master', 'lack', 'all', 'short', 'idle', 'late']
try:
    v.master(); time.sleep(1)
    for i in v.ids: v.vol(i)
    p = wait(v.whole, 60)
    if not p: raise SystemExit('the volume does not start')
    say('primary s%d of 3, kernel %s, %s' % (p, sh('uname -r'), iscsi('--version')))
    other = IQN.replace(':v1', ':v2')
    for what, name, secret in (('a wrong secret', IQN, 'not-the-right-secret'), ('a volume that does not exist', other, SECRET)):
        record(name, secret=secret); t = time.time(); r = iscsi('%s --login' % node(name), ok=False); say('login with %s, %.1f s: %s' % (what, time.time() - t, ' '.join(r.split())[-230:])); iscsi(node(name) + ' -o delete', ok=False)
    record(); t = time.time(); login(); say('login %.1f s; %s -> %s; %s; hosts connected: %s' % (time.time() - t, DEV, disk(), session(), v.guests())); say(tmo())
    q = '/sys/block/%s/queue/' % disk(); say('of the disk: ' + ', '.join('%s %s' % (n, open(q + n).read().strip()) for n in ('logical_block_size', 'physical_block_size', 'max_hw_sectors_kb', 'max_sectors_kb', 'discard_max_bytes', 'write_cache')))
    ios = [IO(1024 * i, 1024, i) for i in range(4)]
    for w in ios: w.start()
    time.sleep(5); say('%d writes per second with four programs' % (sum(w.ops for w in ios) / 5))
    def lap(title):
        """waits until every program writes again, and says how they got through"""
        n = [w.ops for w in ios]; wait(lambda: all(w.ops > k + 3 for w, k in zip(ios, n)), 120); time.sleep(3)
        e = sum((w.errors for w in ios), []); say('%s: longest wait of a write %.1f s, errors %d %s; %s; %s' % (title, max(w.longest() for w in ios), len(e), e[:3], session(), tmo()))
        for w in ios: w.errors = []
    for case in cases:
        if case in ('idle', 'late', 'mpath', 'rules'): continue
        for w in ios: w.worst = 0.0
        p = v.role()[1]; t0 = time.time()
        if case == 'two':
            iscsi('-m iface -I second -o new'); iscsi('-m iface -I second -o update -n iface.initiatorname -v iqn.2026-01.io.example:second-host'); before = set(os.listdir('/sys/block')); record(iface='second')
            iscsi(node(iface='second') + ' --login'); d2 = wait(lambda: set(os.listdir('/sys/block')) - before, 20).pop(); wait(lambda: os.path.exists('/dev/' + d2), 10); time.sleep(2)
            fd = os.open('/dev/' + d2, os.O_RDWR | os.O_DIRECT); put(5000, b'from the second host', fd); os.close(fd)
            say('two: with both sessions: %s' % tmo()); say('two: the second host has it as %s; the first one reads what it wrote: %r; hosts connected: %s' % (d2, get(5000), v.guests())); iscsi(node(iface='second') + ' --logout'); lap('two'); continue
        if case == 'cut':
            n = v.guests(); v.link(False); gone = wait(lambda: v.guests() == 0, 60); say('cut: the storage counts the host as connected for %s (%s before)' % ('%.1f s' % (time.time() - t0) if gone else 'more than 60 s', n))
            time.sleep(max(0, 60 - (time.time() - t0))); v.link(True); lap('cut for 60 s'); say('hosts connected: %s' % v.guests()); continue
        if case == 'crash': v.kill('s%d' % p); say('crash: the process of s%d is killed' % p)
        if case == 'power': v.power(p, False); v.pr['s%d' % p].send_signal(signal.SIGSTOP); say('power: the server s%d is gone' % p)
        if case == 'hang': v.pr['s%d' % p].send_signal(signal.SIGSTOP); say('hang: the process of s%d hangs' % p)
        if case == 'master':
            v.kill('m'); time.sleep(8); say('master: longest wait of a write in 8 s without blockmaster %.1f s' % max(w.longest() for w in ios)); v.master(); time.sleep(10); lap('10 s after its start'); continue
        if case in ('lack', 'all', 'short'):
            away = {'lack': 25, 'all': 20, 'short': 45}[case]; gone = [i for i in v.ids if i != p or case == 'all']; f = '/sys/block/%s/device/timeout' % disk()
            if case == 'short': open(f, 'w').write('5')
            for i in gone: v.kill('s%d' % i)
            if case == 'all': v.kill('m')
            time.sleep(away); say('%s: gone for %d s are %s; longest wait of a write %.1f s, errors %d' % (case, away, ', '.join('s%d' % i for i in gone) + (' and blockmaster' if case == 'all' else ''), max(w.longest() for w in ios), sum(len(w.errors) for w in ios)))
            if case == 'all': v.master(); time.sleep(2) # a blockvolume that finds no master ends with status 75, for its supervisor to start it again; here is none
            for i in gone: v.vol(i)
            open(f, 'w').write('300'); say('all three replicas are healthy again: %s, %.1f s' % (bool(wait(v.whole, 120)), time.time() - t0)); lap(case)
            continue
        n = [w.ops for w in ios]; q = wait(lambda: (lambda r: r[1] if r[1] and r[1] != p else None)(v.role()), 120); say('s%s is primary after %.1f s' % (q, time.time() - t0))
        ok = wait(lambda: all(w.ops > k + 6 for w, k in zip(ios, n)), 150); say('the programs %s after %.1f s' % ('go on' if ok else 'DO NOT GO ON', time.time() - t0))
        if case == 'hang': time.sleep(max(0, 40 - (time.time() - t0))); v.pr['s%d' % p].send_signal(signal.SIGCONT); say('the process of s%d goes on' % p); time.sleep(6)
        lap(case)
        if case != 'hang': v.kill('s%d' % p); case == 'power' and v.power(p, True); v.vol(p)
        say('all three replicas are healthy again: %s, %.1f s' % (bool(wait(v.whole, 120)), time.time() - t0))
    for w in ios: w.stop = True
    for w in ios: w.join(30)
    r = [w.check() for w in ios]; say('CHECK %d blocks, %d wrong; %d writes and reads in all' % (sum(x[0] for x in r), sum(x[1] for x in r), sum(w.ops for w in ios)))
    for w in ios: os.close(w.fd)
    if 'idle' in cases:
        for _ in range(3): time.sleep(7); t0 = time.time(); v.link(False); gone = wait(lambda: v.guests() == 0, 60); say('idle: the storage counts the host as connected for %s' % ('%.1f s' % (time.time() - t0) if gone else 'more than 60 s')); v.link(True); t = time.time(); x = again(lambda: get(5000)); say('back after %.1f s: %r' % (time.time() - t, x))
    for fence in (False, True) if 'late' in cases else ():
        # It opens the disk before the cut, as a guest has: an open() after it waits behind udev's read of sector 0 and never comes to write.
        again(lambda: put(6000, b'before')); w = subprocess.Popen([sys.executable, '-c', WRITER, os.path.realpath(DEV), '6000', 'late'], stdin=subprocess.PIPE, stdout=subprocess.PIPE); w.stdout.readline(); time.sleep(3)
        v.link(False); t = time.time(); w.stdin.write(b'\n'); w.stdin.flush(); time.sleep(3); n = open('/sys/block/%s/inflight' % disk()).read().split(); w.kill(); time.sleep(1)
        st = open('/proc/%d/stat' % w.pid).read().rsplit(')', 1)[1].split()[0] if w.poll() is None else 'gone'; say('late: no network; a program that writes was killed after 3 s, its state is %s; the disk has %s reads and %s writes on the way' % (st, n[0], n[1]))
        if fence: t1 = time.time(); r = iscsi(node() + ' --logout', ok=False); w.wait(60); say('logout without a network took %.1f s: %s; the program is gone; connections that TCP still has: %s' % (time.time() - t1, r.splitlines()[-1][-120:], sh('nsenter -t 1 -n ss -Htan dst 198.18.0.0/24 || nsenter -t 1 -n ss -tan dst 198.18.0.0/24', ok=False).split('\n')))
        else: time.sleep(20)
        v.link(True); wait(lambda: w.poll() is not None, 90); time.sleep(60 if fence else 10)  # with a logout: long enough for what TCP still sends of the old connection
        if fence: login()
        say('the network is back after %.1f s; %s: the disk holds %r' % (time.time() - t, 'with a logout before' if fence else 'without a logout', again(lambda: get(6000))))
    if 'mpath' in cases:
        def second(on):
            if on: record(iface='second')
            iscsi(node(iface='second') + (' --login' if on else ' --logout')); time.sleep(5)
        maps = lambda: sh('nsenter -t 1 -n multipath -l', ok=False).splitlines()[:1] or 'no map'
        iscsi('-m iface -I second -o new', ok=False); iscsi('-m iface -I second -o update -n iface.initiatorname -v iqn.2026-01.io.example:second-host')
        say('mpath: not installed yet:', tmo()); say(sh('H="nsenter -t 1 -n"; $H yum -q -y install device-mapper-multipath 2>&1 | tail -n 3; modprobe dm-multipath; modprobe dm-round-robin; $H mpathconf --enable --with_multipathd y; rpm -q device-mapper-multipath; grep -v "^#" /etc/multipath.conf', ok=False))
        flush = lambda: sh('nsenter -t 1 -n multipath -F', ok=False)
        fresh(); time.sleep(5); say('mpath: one session:', tmo(), maps()); second(True); say('mpath: two sessions:', tmo(), maps()); flush()
        fresh(); time.sleep(5); say('mpath: one session, the disk is known by now:', tmo(), maps()); flush()
        open('/etc/multipath.conf', 'a').write('blacklist {\n  device {\n    vendor "SeaweedF"\n    product ".*"\n  }\n}\n'); sh('systemctl restart multipathd')
        fresh(); second(True); say('mpath: two sessions, our disks on the blacklist:', tmo(), maps()); fresh()
    if 'rules' in cases:
        H, zs = 'nsenter -t 1 -n ', 'devices {\n\tdevice {\n\t\tfeatures "0"\n\t\tno_path_retry "fail"\n\t\tproduct ".*"\n\t\tvendor ".*"\n\t}\n}\n'
        foreign = 'defaults {\n}\nblacklist {\n\tdevice {\n\t\tvendor "IBM"\n\t\tproduct "3S42"\n\t}\n\twwid "36001405913ad48768b84db39bbcc5cb0"\n}\n' + zs
        ours = 'blacklist {\n  device {\n    vendor "SeaweedF"\n    product "BlockVol"\n  }\n}\n'
        wwid = sh("/usr/lib/udev/scsi_id -g -u /dev/" + disk()); say('rules: the wwid is', wwid)
        drop = '/etc/multipath/conf.d/seaweed-block.conf'
        def state(): return '%s; map: %s; in the configuration of multipathd: %s' % (tmo(), sh(H + 'multipath -l', ok=False).split('\n')[0] or 'none', sh(H + "multipathd -k'show config' | grep -cE 'SeaweedF|%s|\\^sd'" % wwid, ok=False))
        def trial(title, main, extra):
            sh(H + 'multipath -F; rm -f /etc/multipath.conf %s /etc/multipath/wwids; mkdir -p /etc/multipath/conf.d; %s mpathconf --enable --with_multipathd y' % (drop, H), ok=False)
            if main: open('/etc/multipath.conf', 'w').write(main)
            if extra: open(drop, 'w').write(extra)
            sh('systemctl restart multipathd'); time.sleep(2); fresh(); time.sleep(8); say('rules: %s: after the login: %s' % (title, state()))
            sh(H + 'mpathconf --enable --with_multipathd y; systemctl reload multipathd', ok=False); time.sleep(5); say('rules: %s: after ZStack enabled multipath once more: %s' % (title, state())); sh('cat /etc/multipath.conf %s > "run/conf %s.log"' % (drop, title), ok=False)
            ios = [IO(1024 * i, 1024, i) for i in range(4)]
            for w in ios: w.start()
            time.sleep(3); p = v.role()[1]; n = [w.ops for w in ios]; t0 = time.time(); v.kill('s%d' % p); q = wait(lambda: (lambda r: r[1] if r[1] and r[1] != p else None)(v.role()), 120); time.sleep(3); n = [w.ops for w in ios]
            on = wait(lambda: all(w.ops > k + 6 for w, k in zip(ios, n)), 150); t1 = time.time() - t0; time.sleep(3)
            for w in ios: w.stop = True
            for w in ios: w.join(60)
            e = sum((w.errors for w in ios), []); c = [w.check() for w in ios]
            say('rules: %s: s%d killed, s%s is primary, the programs %s after %.1f s, longest wait of a write %.1f s, errors %d %s; CHECK %d blocks, %d wrong; %s' % (title, p, q, 'go on' if on else 'DO NOT GO ON', t1, max(w.longest() for w in ios), len(e), e[:2], sum(x[0] for x in c), sum(x[1] for x in c), state()))
            for w in ios: os.close(w.fd)
            v.vol(p); say('rules: all three replicas are healthy again: %s' % bool(wait(v.whole, 120)))
        def attempt(*a):
            try: trial(*a)
            except (Exception, SystemExit) as e: say('rules: %s: STOPPED: %r' % (a[0], e))
        attempt('no rule', None, None)
        open(drop, 'w').write(ours); sh('systemctl reload multipathd'); time.sleep(5); say('rules: the rule comes after the login, with a reload:', state())
        attempt('device, conf.d alone', None, ours)
        attempt('device, conf.d and a blacklist of ZStack', foreign, ours)
        attempt('wwid, conf.d and a blacklist of ZStack', foreign, 'blacklist {\n  wwid "%s"\n}\n' % wwid)
        attempt('devnode, conf.d and a blacklist of ZStack', foreign, 'blacklist {\n  devnode "^sd[a-z]+$"\n}\n')
    iscsi(node() + ' --logout'); time.sleep(1); say('logout: the device is %s; hosts connected: %s' % ('STILL THERE' if os.path.exists(DEV) else 'gone', v.guests()))
    v.kill('m'); t = time.time(); r = iscsi(node() + ' --login', ok=False); say('login without blockmaster, %.1f s: %s' % (time.time() - t, ' '.join(r.split())[-230:]))
finally:
    print(sh('dmesg | grep -iE "iscsi|timed out after|connection[0-9]|I/O error|blk_update|sd [0-9]" | tail -n 30', ok=False)[-2500:])
    print(sh("grep -h 'portal:' run/m.log | cut -c1-220 | sort | uniq -c | sort -rn | head -n 20", ok=False))
    for n in list(v.pr): v.kill(n)
    sh('dmesg -T > run/dmesg.log; journalctl --no-pager -u multipathd -u iscsid > run/journal.log 2>&1; multipath -ll > run/multipath.log 2>&1', ok=False)
    out = os.environ.get('OUT')
    if out: sh('tar czf %s/logs.tgz run/*.log' % out, ok=False)
