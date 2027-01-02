#!/usr/bin/env python3
# on the cluster that k3szs.sh made: a host that is no part of it (n2's own initiator) uses volumes through the portal, as a hypervisor does
import json, os, re, subprocess, sys, time
TOP, OUT = os.environ['TOP'], os.environ['OUT']; VM = ['bash', TOP + '/swbci/vm.sh']; IP = {'n1': '192.168.77.11', 'n2': '192.168.77.12', 'n3': '192.168.77.13'}
t0 = time.time(); bad = []
def say(*a): print('%6.1f' % (time.time() - t0), *a, flush=True)
def check(what, ok, more=''): say('ok  ' if ok else 'BAD ', what, more); ok or bad.append(what)
def run(cmd, t=120, stdin=None):
    try: r = subprocess.run(cmd, input=stdin, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, universal_newlines=True, timeout=t); return r.returncode, r.stdout
    except subprocess.TimeoutExpired: return 124, 'timed out'
def on(n, s, t=120): return run(VM + ['ssh', n, s], t)
def k(*a, **kw): return run(['kubectl'] + list(a), **kw)
def deps():
    rc, o = k('get', 'deploy', '-A', '-l', 'app=sw-blockvolume', '-o', 'json'); return json.loads(o)['items'] if rc == 0 else []
def wait(f, secs, step=1):
    end = time.time() + secs
    while time.time() < end:
        v = f()
        if v: return v
        time.sleep(step)
    return f()
def args(d): c = d['spec']['template']['spec']['containers'][0]; return dict((x[2:].split('=', 1) + [''])[:2] for x in c.get('command', [])[1:] + c.get('args', []) if x.startswith('--'))
def node(d): return d['spec']['template']['spec']['nodeSelector']['kubernetes.io/hostname']

rc, o = k('get', 'sc', '-o', 'name'); sc = o.strip().split('/')[-1]; say('class', sc)
pvc = {'apiVersion': 'v1', 'kind': 'PersistentVolumeClaim', 'metadata': {'name': 'zs'}, 'spec': {'accessModes': ['ReadWriteOnce'], 'storageClassName': sc, 'resources': {'requests': {'storage': '1Gi'}}}}
t = time.time(); k('apply', '-f', '-', stdin=json.dumps(pvc)); ds = wait(lambda: (lambda d: len(d) == 3 and d)(deps()), 120); check('three replicas', bool(ds), '%.1f s' % (time.time() - t))
a = args(ds[0]); say('args', {x: a.get(x) for x in ('write-through', 'replication-ack', 'iscsi-iqn', 'iscsi-listen')}); check('write-through', all('write-through' in args(d) for d in ds)); iqn = a['iscsi-iqn']
rc, o = k('-n', 'kube-system', 'get', 'pods', '-o', 'json'); portal = next(p['status']['hostIP'] for p in json.loads(o)['items'] if 'blockmaster' in p['metadata']['name']) + ':3259'; say('portal', portal, iqn)
H = 'n2'; N = "iscsiadm -m node -T '%s' -p %s" % (iqn, portal); DEV = '/dev/disk/by-path/ip-%s-iscsi-%s-lun-0' % (portal, iqn)
login = '; '.join([N + ' -o new'] + [N + " -o update -n '%s' -v '%s'" % x for x in {'node.startup': 'manual', 'node.session.timeo.replacement_timeout': '86400', 'node.conn[0].timeo.noop_out_interval': '5', 'node.conn[0].timeo.noop_out_timeout': '10', 'node.session.auth.authmethod': 'CHAP', 'node.session.auth.username': 'zstack', 'node.session.auth.password': 'a-secret-of-16-or-more'}.items()] + [N + ' --login'])
t = time.time(); rc, o = on(H, '( %s ) >/tmp/login 2>&1; for i in $(seq 60); do [ -e %s ] && break; sleep 0.5; done; tail -3 /tmp/login; ls -l %s' % (login, DEV, DEV)); check('login through the portal with CHAP', rc == 0, '%.1f s %s' % (time.time() - t, o.strip()[-300:] if rc else ''))
rc, o = on(H, "echo 300 > /sys/block/$(basename $(readlink -f %s))/device/timeout; dd if=/dev/urandom of=/root/img bs=1M count=200 2>/dev/null; time dd if=/root/img of=%s bs=1M oflag=direct" % (DEV, DEV)); check('200 MiB written', rc == 0, o.strip().replace('\n', ' ')[-160:])

def serving():
    rc, o = on(H, "iscsiadm -m session -P1 | grep -A8 '%s' | grep 'Current Portal'" % iqn); m = re.search(r'Current Portal: ([0-9.]+):', o); return next((n for n, ip in IP.items() if m and m.group(1) == ip), None)
# a writer that notes each block the disk took; the longest wait and the errors are what a guest would see
W = r'''
import os, sys, time, mmap
fd = os.open(sys.argv[1], os.O_RDWR | os.O_DIRECT); b = mmap.mmap(-1, 4096); i = 0; worst = 0
while not os.path.exists('/tmp/stopw'):
    b.seek(0); b.write(b'%020d' % i + b'x' * 4076); t = time.time()
    try: os.pwrite(fd, b, 300 * 1048576 + i % 50000 * 4096)
    except OSError as e: print('ERROR', i, e, flush=True); break
    worst = max(worst, time.time() - t); i += 1
print('wrote', i, 'worst %.1f' % worst, flush=True); os.close(fd)
fd = os.open(sys.argv[1], os.O_RDONLY | os.O_DIRECT); lost = 0
for j in range(max(0, i - 50000), i):
    os.preadv(fd, [b], 300 * 1048576 + j % 50000 * 4096); b.seek(0); lost += b.read(20) != b'%020d' % j
print('lost', lost, flush=True)
'''
open(OUT + '/w.py', 'w').write(W); run(VM + ['put', H, OUT + '/w.py', '/root'])
for rnd in range(3):
    first = serving(); on(H, 'rm -f /tmp/stopw; nohup python3 /root/w.py %s > /tmp/w.out 2>&1 &' % DEV); time.sleep(5)
    d = next(d for d in deps() if node(d) == first); name = d['metadata']['name']
    if rnd < 2: on(first, "pkill -9 -f '[b]lockvolume.*%s'" % args(d)['volume-id']); how = 'process killed'
    else: k('-n', d['metadata']['namespace'], 'delete', 'pod', '-l', 'replica-id=' + args(d)['replica-id'], '--wait=false'); k('-n', d['metadata']['namespace'], 'rollout', 'restart', 'deploy/' + name); how = 'deployment restarted'
    t = time.time(); moved = wait(lambda: (lambda n: n and n != first)(serving()), 90); time.sleep(20); on(H, 'touch /tmp/stopw'); o = wait(lambda: (lambda o: 'lost' in o and o)(on(H, 'cat /tmp/w.out')[1]), 120) or on(H, 'cat /tmp/w.out')[1]
    check('round %d: %s on %s, the writer goes on' % (rnd, how, first), 'lost 0' in o and 'ERROR' not in o, 'now on %s: %s' % (serving(), o.strip().replace('\n', ', ')))
    ready = wait(lambda: all(d.get('status', {}).get('readyReplicas') for d in deps()), 120); time.sleep(40); check('three replicas again', bool(ready))
rc, o = on(H, 'cmp -n 209715200 /root/img %s && echo same' % DEV); check('the first 200 MiB are the same', 'same' in o, o[-200:])
# a replica that is not the primary stops when it is told to
first = serving(); d = next(d for d in deps() if node(d) != first); rc, o = on(node(d), "p=$(pgrep -f '[b]lockvolume.*%s' | head -1); s=$(date +%%s%%N); kill -TERM $p; for i in $(seq 400); do kill -0 $p 2>/dev/null || break; sleep 0.1; done; echo $(( ($(date +%%s%%N) - s) / 1000000 )) ms" % args(d)['volume-id']); check('a replica that is not the primary stops', rc == 0 and int(o.split()[-2]) < 5000, o.strip()); time.sleep(10)
rc, o = on(H, N + ' --logout; ' + N + ' -o delete; iscsiadm -m session 2>&1 | grep -c ' + iqn); check('logout', o.strip().endswith('0'), o.strip()[-200:])
before = [on(n, "find /var/lib/sw-block -path '*%s*' -type f | wc -l; df -m /var/lib/sw-block | tail -1 | awk '{print $3}'" % args(d)['volume-id'])[1].split() for n in IP]; say('files and MiB used on each node', before)
t = time.time(); k('delete', 'pvc', 'zs'); gone = wait(lambda: not deps(), 300); check('the replicas are gone', bool(gone), '%.1f s' % (time.time() - t))
after = wait(lambda: (lambda x: all(y[0] == '0' for y in x) and x)([on(n, "find /var/lib/sw-block -path '*%s*' -type f | grep -v '/master/' | wc -l; df -m /var/lib/sw-block | tail -1 | awk '{print $3}'" % args(d)['volume-id'])[1].split() for n in IP]), 60, 3); check('their data is gone', bool(after), after)
say('%d bad: %s' % (len(bad), bad)); sys.exit(bool(bad))
