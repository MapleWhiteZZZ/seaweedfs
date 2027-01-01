#!/bin/bash
# vmbasic.sh [mib=200]: the shortest run on real kernels. Only on one of GitHub's machines.
# Three replicated volumes (three replicas, sync-quorum) run on the machine itself. el7 (4.19) logs in to v1 by iSCSI; el9 (5.14) logs in to v2 by iSCSI and connects v3 by NVMe/TCP.
# Each guest makes XFS and writes <mib> MiB with a checksum. While one program per volume writes synchronous 4 KiB blocks, the primaries of all three are killed. Every volume has one
# fixed address (a DNAT rule on the machine, as a Service is in a cluster) that is turned to the new primary, so the guest's session reconnects by itself. Then everything is read back.
# Heartbeats every 200 ms and a freshness window of 8 s: the times of the failover are shorter than with the defaults.
#   python3 tools/gha.py run <name> <worktree> add=tools/gha/vm.sh add=tools/gha/vmbasic.sh "sh script=vmbasic.sh bins=1 minutes=15"
[ "${GITHUB_ACTIONS:-}" = true ] || { echo "only on one of GitHub's machines"; exit 1; }
exec python3 -I -u - "$@" <<'PY'
import json, os, shutil, subprocess, sys, threading, time, urllib.request
kw = dict(a.split('=', 1) for a in sys.argv[1:]); MIB = int(kw.get('mib', 200))
B, D, OUT, H = os.path.abspath('bin-head'), os.path.abspath('run'), os.environ.get('OUT', os.path.abspath('out')), '192.168.77.1'
USER, SECRET = 'somebody', 'a-secret-of-16-or-more'
#        volume: (guest, protocol, fixed port)
VOLS = {1: ('a', 'iscsi', 3261), 2: ('b', 'iscsi', 3262), 3: ('b', 'nvme', 4420)}
t00, pr = time.time(), {}
def say(*a): print('%6.1f ' % (time.time() - t00) + ' '.join(str(x) for x in a), flush=True)

GUEST = r'''
import hashlib, json, mmap, os, struct, subprocess, sys, time
def sh(c, ok=True, t=300):
    r = subprocess.run(['bash', '-c', c], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, universal_newlines=True, timeout=t)
    if ok and r.returncode: raise SystemExit('%s: rc=%d %s' % (c, r.returncode, r.stdout[-500:]))
    return r.stdout.strip()
cmd, v, proto, port = sys.argv[1:5]
H, mnt, st = '192.168.77.1', '/mnt/v' + v, '/root/v' + v
iqn, nqn = 'iqn.2026-01.io.example:v' + v, 'nqn.2026-01.io.example:v' + v
def device():
    if proto == 'iscsi':
        p = '/dev/disk/by-path/ip-%s:%s-iscsi-%s-lun-0' % (H, port, iqn)
        return os.path.realpath(p) if os.path.exists(p) else None
    for c in os.listdir('/sys/class/nvme') if os.path.isdir('/sys/class/nvme') else []:
        if open('/sys/class/nvme/%s/subsysnqn' % c).read().strip() == nqn:
            d = '/dev/%sn1' % c
            return d if os.path.exists(d) else None
def sha(p):
    h = hashlib.sha256()
    with open(p, 'rb') as f:
        for b in iter(lambda: f.read(1 << 20), b''): h.update(b)
    return h.hexdigest()
if cmd == 'attach':
    if proto == 'iscsi':
        sh('modprobe iscsi_tcp && systemctl start iscsid')
        n = 'iscsiadm -m node -T %s -p %s:%s' % (iqn, H, port)
        sh(n + ' -o new')
        for k, x in (('session.auth.authmethod', 'CHAP'), ('session.auth.username', sys.argv[5]), ('session.auth.password', sys.argv[6])): sh("%s -o update -n node.%s -v %s" % (n, k, x))
        sh(n + ' --login', t=60)
    else:
        sh('modprobe nvme-tcp && nvme connect -t tcp -a %s -s %s -n %s --reconnect-delay=2 --ctrl-loss-tmo=600' % (H, port, nqn), t=60)
    for i in range(300):
        if device(): break
        time.sleep(0.1)
    print('%s %s' % (proto, device() or sys.exit('no disk appears')))
elif cmd == 'fill':
    mib = int(sys.argv[5]); d = device(); t = time.time()
    sh('mkfs.xfs -q -f %s' % d); t1 = time.time() - t
    sh('mkdir -p %s && mount %s %s' % (mnt, d, mnt))
    sh('head -c %d /dev/urandom > /dev/shm/src%s' % (mib << 20, v))
    open(st + '.sha', 'w').write(sha('/dev/shm/src' + v))
    t = time.time(); sh('dd if=/dev/shm/src%s of=%s/data bs=1M oflag=direct conv=fsync 2>/dev/null' % (v, mnt)); t2 = time.time() - t
    os.unlink('/dev/shm/src' + v)
    print('mkfs.xfs %.1f s, %d MiB written in %.1f s (%.0f MiB/s)' % (t1, mib, t2, mib / t2))
elif cmd == 'load':
    fd = os.open(mnt + '/log', os.O_WRONLY | os.O_CREAT | os.O_DIRECT | os.O_DSYNC, 0o600)
    m = mmap.mmap(-1, 4096); seq, worst, errors, acked, last = 0, 0.0, [], {}, 0
    def note(done):
        json.dump({'ops': seq, 'worst': worst, 'errors': errors[:5], 'nerr': len(errors), 'acked': acked, 'seq': seq, 'done': done}, open(st + '.tmp', 'w'))
        os.rename(st + '.tmp', st + '.load')
    while not os.path.exists(st + '.stop') and len(errors) < 20:
        seq += 1; slot = seq % 25600; m[:] = struct.pack('<QQ', slot, seq) * 256; t = time.time()
        try:
            os.lseek(fd, slot * 4096, 0); os.write(fd, m); acked[slot] = seq
        except OSError as e: errors.append('%s after %.1f s' % (e, time.time() - t)); time.sleep(0.5)
        worst = max(worst, time.time() - t)
        if time.time() - last > 0.3: note(False); last = time.time()
        time.sleep(0.005)
    note(True)
elif cmd == 'ops':
    print(json.load(open(st + '.load'))['ops'] if os.path.exists(st + '.load') else 0)
elif cmd == 'stop':
    open(st + '.stop', 'w').close()
    for i in range(600):
        j = json.load(open(st + '.load'))
        if j['done']: break
        time.sleep(0.2)
    print('%s, %d writes, longest %.1f s, %d errors %s' % ('stopped' if j['done'] else 'STILL WAITING for a write', j['ops'], j['worst'], j['nerr'], j['errors']))
elif cmd == 'verify':
    d = device()
    if not d: sys.exit('the disk is gone')
    sh('umount %s' % mnt); sh('echo 3 > /proc/sys/vm/drop_caches'); rep = sh('xfs_repair -n %s > %s.repair 2>&1; echo $?' % (d, st))
    sh('mount %s %s' % (d, mnt))
    ok = sha(mnt + '/data') == open(st + '.sha').read()
    j = json.load(open(st + '.load')); bad = 0
    with open(mnt + '/log', 'rb') as f:
        for slot, s in j['acked'].items():
            f.seek(int(slot) * 4096); b = f.read(16)
            got = struct.unpack('<QQ', b) if len(b) == 16 else (-1, -1)
            bad += got[0] != int(slot) or not s <= got[1] <= j['seq']
    print('checksum of data %s, %d acknowledged blocks of the log, %d wrong, xfs_repair -n rc=%s' % ('ok' if ok else 'WRONG', len(j['acked']), bad, rep))
    sys.exit(0 if ok and not bad and rep == '0' else 1)
'''

def run(c, t=600):
    try:
        r = subprocess.run(c, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors='replace', timeout=t)
        return r.returncode, r.stdout.strip()
    except subprocess.TimeoutExpired: return 124, 'no answer in %d s' % t
def vm(*a, t=600): return run(['bash', 'swbci/vm.sh', *a], t)
def sudo(c): return run(['sudo', 'bash', '-c', c])
def guest(k, what, *a, t=300):
    n, proto, port = VOLS[k]
    return vm('ssh', n, 'timeout %d python3 /root/g.py %s %d %s %d %s' % (t, what, k, proto, port, ' '.join(a)), t=t + 30)
def each(f):
    """f(volume) for all volumes at once; the lines in the order of the volumes"""
    out = {}
    ts = [threading.Thread(target=lambda k=k: out.__setitem__(k, f(k))) for k in VOLS]
    for t in ts: t.start()
    for t in ts: t.join()
    return [(k, out[k]) for k in sorted(out)]
def step(what, *a, t=300):
    bad = 0
    for k, (rc, text) in each(lambda k: guest(k, what, *a, t=t)):
        n, proto, _ = VOLS[k]
        say('v%d %s %s %s: %s' % (k, 'el7' if n == 'a' else 'el9', proto, what, ' '.join(text.split())[-300:]) + (' rc=%d' % rc if rc else ''))
        bad |= rc
    return not bad

def at(k, i, x): return '127.0.0.1:%d' % (9000 + k * 100 + i * 10 + x)
def front(k, i): return '%s:%d' % (H, 3300 + k * 10 + i)
def spawn(name, args): pr[name] = subprocess.Popen(args, stdout=open('%s/%s.log' % (D, name), 'ab'), stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, cwd=D)
def start():
    spec = 'nodes:\n' + ''.join('  - {server_id: v%ds%d, data_addr: "%s", ctrl_addr: "%s"}\n' % (k, i, at(k, i, 0), at(k, i, 1)) for k in VOLS for i in (1, 2, 3)) + 'volumes:\n'
    for k in VOLS:
        spec += '  - id: v%d\n    size_bytes: %d\n    replication_factor: 3\n    placements:\n' % (k, 1 << 30) + ''.join('      - {server_id: v%ds%d, replica_id: r%d}\n' % (k, i, i) for i in (1, 2, 3))
    open(D + '/spec.yaml', 'w').write(spec)
    spawn('m', [B + '/blockmaster', '--authority-store', D + '/m', '--lifecycle-store', D + '/l', '--listen', '127.0.0.1:9333', '--cluster-spec', D + '/spec.yaml', '--expected-slots-per-volume', '3',
                '--lifecycle-product-loop-interval', '200ms', '--freshness-window', '8s', '--launcher-replication-ack', 'sync-quorum'])
    time.sleep(1)
    for k, (_, proto, _) in VOLS.items():
        for i in (1, 2, 3):
            n = 'v%ds%d' % (k, i)
            for x in ('store', 'locks'): os.makedirs('%s/%s/%s' % (D, n, x), mode=0o700)
            f = (['--iscsi-listen', front(k, i), '--iscsi-iqn', 'iqn.2026-01.io.example:v%d' % k, '--allow-external-iscsi-bind', '--iscsi-chap-username', USER, '--iscsi-chap-secret', SECRET] if proto == 'iscsi' else
                 ['--nvme-listen', front(k, i), '--nvme-subsysnqn', 'nqn.2026-01.io.example:v%d' % k, '--allow-external-nvme-bind'])
            spawn(n, [B + '/blockvolume', '--volume-lock-dir-test-only', '%s/%s/locks' % (D, n), '--master', '127.0.0.1:9333', '--server-id', n, '--volume-id', 'v%d' % k, '--replica-id', 'r%d' % i, '--data-addr', at(k, i, 0), '--ctrl-addr', at(k, i, 1),
                      '--status-addr', at(k, i, 2), '--durable-root', '%s/%s/store' % (D, n), '--durable-impl', 'walstore', '--durable-blocks', str(1 << 18), '--durable-blocksize', '4096', '--heartbeat-interval', '200ms', '--t1-readiness',
                      '--replication-ack', 'sync-quorum', '--recovery-mode', 'dual-lane', *f])
def get(k, i, path):
    try: return json.load(urllib.request.urlopen('http://%s%s?volume=v%d' % (at(k, i, 2), path, k), timeout=1))
    except (OSError, ValueError): return None
def role(k):
    best = (0, 0)
    for i in (1, 2, 3):
        s = get(k, i, '/status') if 'v%ds%d' % (k, i) in pr else None
        if s and s.get('Healthy') and s.get('AuthorityRole') == 'primary': best = max(best, (s['Epoch'], i))
    return best
def whole(k):
    p = role(k)[1]
    s = {x['ReplicaID']: x['State'] for x in (p and get(k, p, '/status/peers') or {}).get('Peers') or []}
    return p if len(s) == 2 and all(x == 'healthy' for x in s.values()) else 0
to = {}
def turn(k, i):
    """the fixed address of volume k goes to replica i"""
    rule = lambda i: '-i swb0 -p tcp -d %s --dport %d -j DNAT --to-destination %s' % (H, VOLS[k][2], front(k, i))
    rc, text = sudo('iptables -t nat -I PREROUTING ' + rule(i) + (' && iptables -t nat -D PREROUTING ' + rule(to[k]) if k in to else ''))
    if rc: raise RuntimeError(text)
    to[k] = i
def wait(f, secs, step=0.1):
    end = time.time() + secs
    while time.time() < end:
        v = f()
        if v: return v
        time.sleep(step)
    return f()

def main():
    rc, text = vm('image', 'el7', 'el9', t=600)
    say(text[-2500:])
    if rc: return 1
    for n, k in (('a', 'el7'), ('b', 'el9')):
        rc, text = vm('up', n, k, '3000', '2')
        say(text[-2500:])
        if rc: return 1
    shutil.rmtree(D, ignore_errors=True); os.makedirs(D)
    open(D + '/g.py', 'w').write(GUEST)
    for n in ('a', 'b'):
        rc, text = vm('put', n, D + '/g.py', '/root')
        if rc: say('put', text[-300:]); return 1
        say(n, vm('ssh', n, 'uname -r; cat /etc/redhat-release')[1].replace('\n', ', '))
    start()
    if not wait(lambda: all(whole(k) for k in VOLS), 90, 0.5):
        say('not all volumes become whole: primaries %s' % {k: role(k) for k in VOLS}); return 1
    for k in VOLS: turn(k, role(k)[1])
    say('three volumes of 1 GiB, three healthy replicas each')
    if not step('attach', USER, SECRET, t=90): return 1
    if not step('fill', str(MIB)): return 1
    for k in VOLS:
        n, proto, port = VOLS[k]
        vm('ssh', n, 'nohup python3 /root/g.py load %d %s %d > /root/v%d.out 2>&1 < /dev/null &' % (k, proto, port, k))
    time.sleep(8)
    old = {k: role(k) for k in VOLS}
    before = {k: int(guest(k, 'ops', t=20)[1] or 0) for k in VOLS}
    say('writes in 8 s before the kill: %s' % before)
    for k, (e, i) in old.items(): p = pr.pop('v%ds%d' % (k, i)); p.kill(); p.wait()
    t0, new = time.time(), {}
    while len(new) < len(VOLS) and time.time() - t0 < 90:
        for k in VOLS:
            if k in new: continue
            e, i = role(k)
            if e > old[k][0]: turn(k, i); new[k] = (e, i); say('v%d: r%d was killed, r%d serves epoch %d after %.1f s' % (k, old[k][1], i, e, time.time() - t0))
        time.sleep(0.1)
    if len(new) < len(VOLS): say('no new primary after 90 s for', sorted(set(VOLS) - set(new)))
    def resumed(k):
        a = int(guest(k, 'ops', t=20)[1] or 0) if k in new else 0
        time.sleep(1)
        return wait(lambda: int(guest(k, 'ops', t=20)[1] or 0) > a, 60, 1) if k in new else False
    ok = len(new) == len(VOLS)
    for k, r in each(resumed):
        say('v%d: writes go on after the change: %s, %.1f s after the kill at the latest' % (k, 'yes' if r else 'NO', time.time() - t0)); ok &= bool(r)
    time.sleep(10)
    ok &= step('stop', t=150)
    ok &= step('verify', t=300)
    return 0 if ok else 1

rc = 1
try: rc = main()
finally:
    os.makedirs(OUT, exist_ok=True)
    if pr:
        for n in ('a', 'b'): open('%s/%s.dmesg' % (OUT, n), 'w').write(vm('ssh', n, 'dmesg | tail -n 400', t=30)[1])
        if rc: say('el9 kernel says: ' + vm('ssh', 'b', "dmesg | grep -i -E 'nvme|I/O error|xfs|session' | tail -n 8", t=30)[1][-900:]); say('el7 kernel says: ' + vm('ssh', 'a', "dmesg | grep -i -E 'I/O error|xfs|session' | tail -n 5", t=30)[1][-600:])
    for n, p in pr.items(): p.kill()
    for f in os.listdir(D) if os.path.isdir(D) else []:
        if f.endswith('.log'): open(OUT + '/' + f, 'w').write(''.join(open(D + '/' + f, errors='replace').readlines()[-3000:]))
    for n in ('a', 'b'): vm('down', n, t=30)
    say('total %.0f s, rc=%d' % (time.time() - t00, rc))
sys.exit(rc)
PY
