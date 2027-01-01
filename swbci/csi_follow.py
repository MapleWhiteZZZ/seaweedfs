#!/usr/bin/env python3
"""csi_follow.py <bin dir> <blockcsi> [proto=nvme|iscsi] [fs=ext4|xfs] [rounds=1] [how=kill|cut|disk|quorum|forget] [guest=writes|idle] [mib=100] [kib=40] [files=100] [vargs='--write-through'] [wait=90] [back=0] [out=40] [paths=1]
tools/follow.py for a slow VM, with one more fault. Three replicas (sync-quorum). One fixed address (a stand-in for a Kubernetes Service) sends each new connection to the replica that the master publishes; the kernel
connects to it once and has a filesystem on the disk.
how=kill: the primary's process is killed, and started again once another replica serves.
how=cut: the primary lives and loses only its connections to blockmaster, until another replica serves; then they are back and the old primary learns that it was replaced.
  back=60: the old primary stays cut off that long after another replica was published, and does not learn that it was replaced, while the guest writes.
how=quorum: the two other replicas are killed at once and started again after out seconds: the primary lives and has no quorum.
how=forget (NVMe/TCP): the host's connections are lost; it connects its admin queue again, the target loses that one, and then the host's data queue comes with a controller number
  that the target does not know: what it does too when the primary has changed in between.
how=disk (one round): the primary's disk fails: a file size limit of 0 on its process, so each write of a file fails; the process, its connections and its heartbeats go on.
paths=3 (NVMe/TCP): no fixed address; the kernel connects to the three replicas themselves, each one a path of its native multipath.
guest=idle: the guest does no I/O from the fault until it is over.
Printed: how long the longest write took, the errors that the guest saw, and whether every synced file reads back right (page cache dropped)."""
import hashlib, os, re, resource, signal, socket, subprocess, sys, threading, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from csilib import Csi, S, sh
signal.signal(signal.SIGTERM, lambda *a: sys.exit('stopped by SIGTERM'))
kw = dict(a.split('=', 1) for a in sys.argv[3:]); proto, fs, rounds, how, WAIT = kw.get('proto', 'nvme'), kw.get('fs', 'ext4'), int(kw.get('rounds', 1)), kw.get('how', 'kill'), float(kw.get('wait', 90))
SIZE, FILES, idle, KIB = int(kw.get('mib', 100)) << 20, int(kw.get('files', 100)), kw.get('guest', 'writes') == 'idle', int(kw.get('kib', 40))
BACK, OUT = float(kw.get('back', 0)), float(kw.get('out', 40)); t0 = time.time(); done = threading.Event()
def say(m): print('%6.1f s: %s' % (time.time() - t0, m), flush=True)
class Fwd:
    """a TCP forwarder: every connection goes to to(); cut: the open ones end and new ones too"""
    def __init__(s, at, to): s.to, s.open, s.cut, s.lose, s.last = to, set(), False, 0, None; s.l = socket.create_server(at); s.port = s.l.getsockname()[1]; threading.Thread(target=s.serve, daemon=True).start()
    def pump(s, a, b):
        try:
            while True:
                d = a.recv(1 << 20)
                if not d: break
                b.sendall(d)
        except OSError: pass
        for x in (a, b):
            try: x.shutdown(socket.SHUT_RDWR)
            except OSError: pass
            s.open.discard(x)
    def serve(s):
        while not done.is_set():
            try: k, _ = s.l.accept()
            except OSError: return
            if s.cut: k.close(); continue
            if s.lose:
                s.lose -= 1
                if not s.lose: s.last.shutdown(socket.SHUT_RDWR); time.sleep(1)
            try: u = socket.create_connection(s.to(), 3); u.settimeout(None)
            except OSError: k.close(); continue
            s.last = u
            for x in (k, u): x.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1); s.open.add(x)
            for x, y in ((k, u), (u, k)): threading.Thread(target=s.pump, args=(x, y), daemon=True).start()
    def pull(s, on):
        s.cut = on
        for x in list(s.open) if on else ():
            try: x.shutdown(socket.SHUT_RDWR)
            except OSError: pass
def rd1(p):
    try: return open(p).read().strip()
    except OSError as e: return e.strerror
split = lambda a: (a.rsplit(':', 1)[0], int(a.rsplit(':', 1)[1]))
links = {}   # server -> its way to blockmaster
class C(Csi):
    def spawn(s, name, args, sudo=False):
        if re.fullmatch(r's\d', name):
            if name not in links: links[name] = Fwd(('127.0.0.1', 0), lambda: split(s.m))
            args = ['--master=127.0.0.1:%d' % links[name].port if x.startswith('--master=') else x for x in args]
            if how == 'disk':   # its log goes through a pipe: the limit is for the files that it writes itself
                p = s.pr[name] = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, cwd=s.d); f = open('%s/%s.log' % (s.d, name), 'ab', 0)
                threading.Thread(target=lambda: [f.write(l) for l in p.stdout], daemon=True).start(); return
        super().spawn(name, args, sudo)
target, dev, t, name = [None], None, None, None
c = C(sys.argv[1], sys.argv[2], rf=3, proto=proto, extra_volume=kw.get('vargs', '').split(), extra_master=kw.get('margs', '').split()); FIX = ('127.0.0.9', c.base + 38)
def published(v):
    try: return c.call('Controller/ControllerPublishVolume', volumeId=v['volumeId'], nodeId='s1', volumeCapability=c.cap(fs), volumeContext=v.get('volumeContext', {})).get('publishContext', {})
    except RuntimeError: return {}
def addr(pc): return next((x for k, x in pc.items() if re.search('addr', k, re.I) and re.match(r'127\.0\.0\.\d:\d+$', x)), None)
def follow(v):
    while not done.is_set():
        a = addr(published(v))
        if a and a != target[0]: say('the published primary is %s' % a); target[0] = a
        time.sleep(0.5)
try:
    v = c.create('pvc-1', SIZE, fs); pc = c.wait(lambda: published(v), 120, 'a published target'); print('kernel', os.uname().release, proto, fs, os.path.basename(c.bin), how, 'guest', 'idle' if idle else 'writes', kw.get('vargs', ''), 'published after %.1f s' % (time.time() - t0), flush=True)
    target[0] = addr(pc); data = Fwd(FIX, lambda: split(target[0])); threading.Thread(target=follow, args=(v,), daemon=True).start()
    name = next(x for x in pc.values() if x.startswith(('iqn.', 'nqn.')) and (x.startswith('nqn.') == (proto == 'nvme'))); before = set(os.listdir('/sys/block'))
    if proto == 'nvme':
        for a in [FIX] if kw.get('paths', '1') == '1' else [('127.0.0.%d' % i, split(target[0])[1]) for i in (1, 2, 3)]: sh(*S, 'nvme', 'connect', '-t', 'tcp', '-a', a[0], '-s', str(a[1]), '-n', name, '--ctrl-loss-tmo=600', '--reconnect-delay=2', '--keep-alive-tmo=%s' % kw.get('kato', '5'))
    else: sh(*S, 'iscsiadm', '-m', 'node', '-T', name, '-p', '%s:%d' % FIX, '-o', 'new'); sh(*S, 'iscsiadm', '-m', 'node', '-T', name, '-p', '%s:%d' % FIX, '-l')
    dev = '/dev/' + c.wait(lambda: next((x for x in sorted(set(os.listdir('/sys/block')) - before) if re.match(r'(sd[a-z]+|nvme\d+n\d+)$', x)), None), 60, 'a new disk')
    q = '/sys/block/%s/' % dev[5:]; rd = lambda p: open(p).read().strip() if os.path.exists(p) else '-'
    say('%s write cache: %s, fua: %s, device handler: %s' % (dev, rd(q + 'queue/write_cache'), rd(q + 'queue/fua'), rd(q + 'device/dh_state')))
    t = c.d + '/mnt'; sh('mkdir', '-p', t); c.wait(lambda: os.path.exists(dev), 20, dev); sh('mkfs.' + fs, '-q', dev); sh('mount', dev, t); sh('chmod', '777', t); say('mounted')
    stop, hold, sums, slow, bad, busy = threading.Event(), threading.Event(), {}, [], [], [False]
    def guest():
        n = 0
        while not stop.is_set():
            if hold.is_set(): time.sleep(0.05); continue
            busy[0] = True; n += 1; b = os.urandom(KIB << 10); a = time.time()
            try:
                with open('%s/f%d' % (t, n % FILES), 'wb') as f: f.write(b); f.flush(); os.fsync(f.fileno())
                sums[n % FILES] = hashlib.md5(b).hexdigest()
            except OSError as e:
                sums.pop(n % FILES, None); bad.append('%.1f s: %s' % (time.time() - t0, e.strerror)); time.sleep(1)
                if len(bad) > 3: busy[0] = False; return
            slow.append((time.time() - a, a - t0)); busy[0] = False
    g = threading.Thread(target=guest, daemon=True); g.start(); time.sleep(8); n1 = len(slow); say('%d files written and synced, the longest took %.1f s' % (n1, max(slow)[0] if slow else -1)); hung = False
    for r in range(rounds):
        old = target[0]; s = 's' + old.split(':')[0].split('.')[-1]
        if idle:
            hold.set(); c.wait(lambda: not busy[0], 30, 'the guest to be idle'); time.sleep(1)
        k = time.time()
        if how == 'cut': links[s].pull(True); say('%s is cut from blockmaster' % s)
        elif how == 'disk': resource.prlimit(c.pr[s].pid, resource.RLIMIT_FSIZE, (0, resource.prlimit(c.pr[s].pid, resource.RLIMIT_FSIZE)[1])); say('the disk of %s fails' % s)
        elif how == 'quorum':
            two = [x for x in ('s1', 's2', 's3') if x != s]
            for x in two: c.kill(x)
            say('%s are killed' % ' and '.join(two)); time.sleep(OUT); say('while they were away: errors %s, a write waits %s' % (bad or 'none', busy[0]))
            for x in two: c.spawn(x, c.args[x])
        elif how == 'forget': data.pull(True); data.lose = 2; data.cut = False; say('the connections are lost'); time.sleep(20)
        else: c.kill(s); say('%s is killed' % s)
        while how not in ('quorum', 'forget') and time.time() < k + 120 and target[0] == old: time.sleep(0.1)
        say('the primary is still %s' % target[0] if how in ('quorum', 'forget') else 'another primary is published %.1f s after the fault' % (time.time() - k) if target[0] != old else 'NO other primary in 120 s')
        n0, a = len(slow), time.time()
        if how == 'cut':
            while BACK and time.time() < a + BACK and len(slow) < n0 + 3 and g.is_alive(): time.sleep(0.2)
            if BACK: say('%.0f s later, with %s still cut off, the guest %s; errors %s' % (time.time() - a, s, 'writes again' if len(slow) >= n0 + 3 else 'does NOT write', bad or 'none'))
            else: time.sleep(3)
            links[s].pull(False); say('%s reaches blockmaster again' % s); time.sleep(float(kw.get('learn', 8)))
        n0, a = len(slow), time.time(); hold.clear()
        while time.time() < a + WAIT and len(slow) < n0 + 3 and g.is_alive(): time.sleep(0.2)
        hung = len(slow) < n0 + 3
        say('the guest %s; the longest write so far took %.1f s; errors %s' % ('does NOT write (%s)' % ('it waits in a write' if busy[0] else 'it gave up') if hung else 'writes again', max(slow)[0], bad or 'none'))
        if hung: break
        if how == 'kill': c.spawn(s, c.args[s])
        time.sleep(float(kw.get('rest', 10)))
    stop.set(); g.join(30); w = max(slow); say('the longest write took %.1f s (began at %.1f s), %d writes; errors: %s; mounted %s' % (w[0], w[1], len(slow), bad or 'none', next((l.split()[3].split(',')[0] for l in open('/proc/mounts') if l.split()[1] == t), 'not')))
    if hung and g.is_alive(): print('RESULT: %s %s %s %s: the guest HANGS for %.0f s' % (os.path.basename(c.bin), proto, how, 'idle' if idle else 'writes', WAIT))
    else:
        sh('sync', ok=False); sh('sh', '-c', 'echo 3 > /proc/sys/vm/drop_caches'); d = []
        for n, m in sums.items():
            try:
                if hashlib.md5(open('%s/f%d' % (t, n), 'rb').read()).hexdigest() != m: d.append(n)
            except OSError as e: d.append('%d: %s' % (n, e.strerror))
        print('RESULT: %s %s %s %s: the longest write %.1f s, errors %d, of %d synced files differ: %s' % (os.path.basename(c.bin), proto, how, 'idle' if idle else 'writes', w[0], len(bad), len(sums), d or 'none'))
finally:
    done.set(); print('-- controllers: %s' % (', '.join('%s %s cntlid %s' % (n, rd1('/sys/class/nvme/%s/state' % n), rd1('/sys/class/nvme/%s/cntlid' % n)) for n in sorted(os.listdir('/sys/class/nvme'))) if os.path.isdir('/sys/class/nvme') else '-'))
    print('-- kernel log'); print(sh('sh', '-c', 'dmesg | grep -v -i -E "xfs|EXT4-fs .*mounted" | tail -n %s' % kw.get('dmesg', '30'), ok=False).stdout)
    for s in ('s1', 's2', 's3'):
        l = [x for x in open('%s/%s.log' % (c.d, s), errors='replace').read().splitlines() if re.search('does not serve|ends the connection|not serve|serves nothing|takes no|not taken', x)] if os.path.exists('%s/%s.log' % (c.d, s)) else []
        print('-- %s: %d lines say that it does not serve; the last: %s' % (s, len(l), l[-1][-220:] if l else '-'))
    if os.environ.get('OUT'):   # on a runner: the logs of the processes go with the results
        for n in ('m', 's1', 's2', 's3'):
            if os.path.exists('%s/%s.log' % (c.d, n)):
                with open('%s/%s.log' % (c.d, n), 'rb') as f: f.seek(max(0, os.path.getsize(f.name) - (4 << 20))); b = f.read()
                open('%s/%s-%s-%s-%d-%s.log' % (os.environ['OUT'], os.path.basename(c.bin), proto, how, t0, n), 'wb').write(b)
    if t: sh('umount', '-l', t, ok=False)
    if dev and proto == 'nvme': sh('nvme', 'disconnect', '-n', name, ok=False)
    if dev and proto == 'iscsi': sh('iscsiadm', '-m', 'node', '-T', name, '-p', '%s:%d' % FIX, '-u', ok=False); sh('iscsiadm', '-m', 'node', '-T', name, '-p', '%s:%d' % FIX, '-o', 'delete', ok=False)
    c.close()
