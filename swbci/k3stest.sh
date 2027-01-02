#!/bin/bash
# k3stest.sh <stage>...: on the cluster that k3s.sh made. pvc: an ext4 and an xfs claim, written, read back on the other nodes.
# db: MySQL (redo log and binlog synced at each commit) and Redis (appendfsync always), each a StatefulSet, with clients on the runner that note
# every acknowledged write. kill drain cut master: two rounds each of that fault (db comes first). After each: every noted write is there, the
# filesystems pass a check, and no two nodes had a volume mounted writable at once.
[ "${GITHUB_ACTIONS:-}" = true ] || { echo "only on one of GitHub's machines"; exit 1; }
exec /usr/bin/python3 -u - "$@" <<'PY'
import hashlib, json, os, re, socket, subprocess, sys, threading, time, traceback
import pymysql
TOP, OUT, W, PROTO = (os.environ[k] for k in ('TOP', 'OUT', 'W', 'PROTO'))
VM = ['bash', TOP + '/swbci/vm.sh']
IP = {'n1': '192.168.77.11', 'n2': '192.168.77.12', 'n3': '192.168.77.13'}
NODES = list(IP)
THREE = 'three' in sys.argv
FORCE = 'force' in sys.argv   # the database pods are force-deleted 3 s after the fault, so the new ones are there before the mounts are gone
HANDS = 'hands' not in sys.argv   # hands (off): nobody deletes a pod, and the watch is longer
CTL = 'ctl' in sys.argv       # the CSI controller that attaches volumes is on the machine whose power goes
DEAD = set()          # machines without power
T0 = time.time()
RESULTS, PROBLEMS = [], []
LOG = open(OUT + '/logs/test.log', 'a')

def say(*a):
    line = '%7.1f %s' % (time.time() - T0, ' '.join(str(x) for x in a))
    print(line, flush=True); print(line, file=LOG, flush=True)

def note(*a):
    print('%7.1f %s' % (time.time() - T0, ' '.join(str(x) for x in a)), file=LOG, flush=True)

def problem(s):
    PROBLEMS.append(s); say('PROBLEM:', s)

def sh(cmd, timeout=60, stdin=None):
    try:
        r = subprocess.run(cmd, input=stdin, capture_output=True, text=True, errors='replace', timeout=timeout)
        return r.returncode, r.stdout, r.stderr
    except subprocess.TimeoutExpired:
        return 124, '', 'timed out after %d s' % timeout

def on(node, script, timeout=60):
    return sh(VM + ['ssh', node, script], timeout=timeout)

def live():
    return [n for n in NODES if n not in DEAD]

API = ['n1']
def kubectl(*args, timeout=40, stdin=None, must=False):
    for attempt in range(6):
        rc, o, e = sh(['kubectl', '--server=https://%s:6443' % IP[API[0]], '--request-timeout=%ds' % (timeout - 5), *args], timeout=timeout, stdin=stdin)
        if rc == 0 or not any(x in e for x in ('Unable to connect', 'connection refused', 'i/o timeout', 'no route to host', 'timed out', 'ServiceUnavailable', 'etcdserver', 'TLS handshake', 'EOF')):
            break
        others = [n for n in live() if n != API[0]]
        API[0] = others[attempt % len(others)]
        time.sleep(3)
    if must and rc:
        raise RuntimeError('kubectl %s: %s' % (' '.join(args), e.strip()[-600:]))
    return rc, o, e

def kj(*args):
    rc, o, e = kubectl(*args, '-o', 'json', must=True)
    return json.loads(o)

def apply(objs):
    kubectl('apply', '-f', '-', stdin=json.dumps({'apiVersion': 'v1', 'kind': 'List', 'items': objs}), must=True)

def wait_for(what, f, timeout, every=2):
    end = time.time() + timeout
    while True:
        try:
            v = f()
        except Exception as e:
            v = None; note('wait', what, repr(e)[:300])
        if v:
            return v
        if time.time() > end:
            return None
        time.sleep(every)

# ---------------- volumes, as their own status says
def holders():
    """volume -> [(replica, node, status port)] from blockmaster's Deployments."""
    out = {}
    for d in kj('get', 'deploy', '-A', '-l', 'app=sw-blockvolume')['items']:
        spec = d['spec']['template']['spec']
        args = [a for c in spec['containers'] for a in c.get('command', []) + c.get('args', [])]
        get = lambda k: next((a.split('=', 1)[1] for a in args if a.startswith(k + '=')), '')
        out.setdefault(get('--volume-id'), []).append((get('--replica-id'), spec['nodeSelector']['kubernetes.io/hostname'], get('--status-addr').rsplit(':', 1)[-1]))
    return out

def status(node, port, path, vol):
    rc, o, e = on(node, "curl -sS -m 3 'http://127.0.0.1:%s%s?volume=%s'" % (port, path, vol), timeout=15)
    try:
        return json.loads(o)
    except ValueError:
        return {}

def volume_state(vol, hs):
    """(primary node or None, ready: a primary that serves and two peers it calls healthy, a short text)."""
    prim, ready, text, roles = [], False, [], 0
    for rep, node, port in sorted(hs[vol]):
        if node in DEAD:
            text.append('%s@%s:off' % (rep, node)); continue
        s = status(node, port, '/status', vol)
        if not s:
            text.append('%s@%s:no-answer' % (rep, node)); continue
        role = s.get('AuthorityRole'), s.get('ReplicationRole'), s.get('FrontendPrimaryReady')
        if role[0] == 'primary':
            prim.append(node)
            peers = status(node, port, '/status/peers', vol).get('Peers') or []
            states = [p.get('State') for p in peers]
            ready = bool(role[2]) and len(states) == 2 and all(x == 'healthy' for x in states)
            text.append('%s@%s:primary%s(peers %s)' % (rep, node, '' if role[2] else '-not-ready', ','.join(str(x) for x in states)))
        else:
            text.append('%s@%s:%s' % (rep, node, role[1] or role[0]))
    return (prim[0] if len(prim) == 1 else None), ready and len(prim) == 1, ' '.join(text)

def all_ready(vols, timeout):
    t, last = time.time(), {}
    def f():
        hs = holders(); ok = True
        for v in vols:
            p, ready, text = volume_state(v, hs); last[v] = text; ok = ok and ready
        return ok
    got = wait_for('replicas', f, timeout, every=3)
    for v in vols:
        note('replicas', v[-8:], last.get(v))
    return (time.time() - t) if got else None, last

# ---------------- claims and pods
def claim(name, sc, size):
    return {'apiVersion': 'v1', 'kind': 'PersistentVolumeClaim', 'metadata': {'name': name},
            'spec': {'accessModes': ['ReadWriteOnce'], 'storageClassName': sc, 'resources': {'requests': {'storage': size}}}}

def pod_on(name, node, pvc, script):
    return {'apiVersion': 'v1', 'kind': 'Pod', 'metadata': {'name': name},
            'spec': {'restartPolicy': 'Never', 'nodeSelector': {'kubernetes.io/hostname': node},
                     'containers': [{'name': 'c', 'image': 'busybox:1.36', 'command': ['/bin/sh', '-ec', script], 'volumeMounts': [{'name': 'd', 'mountPath': '/data'}]}],
                     'volumes': [{'name': 'd', 'persistentVolumeClaim': {'claimName': pvc}}]}}

def run_pod(name, node, pvc, script, timeout=240):
    t = time.time()
    apply([pod_on(name, node, pvc, script)])
    def done():
        p = kj('get', 'pod', name)['status']['phase']
        return p if p in ('Succeeded', 'Failed') else None
    phase = wait_for(name, done, timeout)
    _, logs, _ = kubectl('logs', name)
    if phase != 'Succeeded':
        _, d, _ = kubectl('describe', 'pod', name)
        say(name, 'on', node, 'is', phase, '\n' + d[-1500:] + '\n' + logs[-600:])
    kubectl('delete', 'pod', name, '--wait=true', '--timeout=120s', timeout=140)
    return phase == 'Succeeded', time.time() - t, logs

def bound(name):
    return kj('get', 'pvc', name)['status']['phase'] == 'Bound'

def volume_of(name):
    return kj('get', 'pvc', name)['spec']['volumeName']

def classes():
    """The chart's class makes ext4 and refuses expansion; an xfs class is a copy of it with the filesystem named."""
    sc = kj('get', 'sc', 'sw-block-dynamic')
    say('StorageClass of the chart: parameters %s, allowVolumeExpansion=%s' % (sorted(sc['parameters']), sc.get('allowVolumeExpansion')))
    new = {'apiVersion': sc['apiVersion'], 'kind': 'StorageClass', 'metadata': {'name': 'sw-block-xfs'}, 'provisioner': sc['provisioner'],
           'reclaimPolicy': sc['reclaimPolicy'], 'volumeBindingMode': sc['volumeBindingMode'], 'parameters': dict(sc['parameters'], **{'csi.storage.k8s.io/fstype': 'xfs'})}
    apply([new])

def placed(claim_name):
    """The three replica Deployments of a claim's volume are there."""
    return bound(claim_name) and len(holders().get(volume_of(claim_name), [])) == 3

def pool():
    """A claim of 2 GiB with the values as generate-helm-values writes them."""
    apply([claim('pool-probe', 'sw-block-dynamic', '2Gi')])
    if wait_for('2Gi claim', lambda: placed('pool-probe'), 60):
        say('a 2Gi claim is placed with the generated values')
    else:
        _, ev, _ = kubectl('get', 'events', '--field-selector', 'involvedObject.name=pool-probe', '-o', 'custom-columns=M:.message', '--no-headers')
        _, logs, _ = kubectl('-n', 'kube-system', 'logs', 'deploy/sw-blockmaster', '--tail=200')
        v = volume_of('pool-probe') if bound('pool-probe') else '-'
        say('2Gi claim with the generated values: phase %s, no replica after 60 s; last event: %s; blockmaster lines about it: %s' % (
            kj('get', 'pvc', 'pool-probe')['status']['phase'], (ev.strip().splitlines() or ['none'])[-1][:120], [l[-160:] for l in logs.splitlines() if v in l]))
        f = OUT + '/values.day1.yaml'
        text = re.sub(r'(?m)^( +)pool: default$', lambda m: '%spool: default\n%stotalBytes: 10737418240\n%sfreeBytes: 10737418240' % ((m.group(1),) * 3), open(f).read())
        text = re.sub(r'(?m)^( +)totalBytes: 1073741824$', r'\1totalBytes: 10737418240', text)
        open(f, 'w').write(text)
        rc, o, e = sh(['helm', 'upgrade', 'sw-block', TOP + '/seaweed-block/charts/seaweed-block', '-n', 'kube-system', '-f', f, '--wait', '--timeout', '4m'], timeout=260)
        say('helm upgrade with blockNodes[].totalBytes/freeBytes of 10 GiB: rc=%d %s' % (rc, e.strip()[-300:] if rc else ''))
        if wait_for('2Gi claim', lambda: placed('pool-probe'), 45):
            say('the stuck claim is placed after the upgrade alone')
        else:
            say('still not placed 45 s after the upgrade (the upgrade does not restart blockmaster)')
            kubectl('-n', 'kube-system', 'rollout', 'restart', 'deploy/sw-blockmaster', must=True)
            kubectl('-n', 'kube-system', 'rollout', 'status', 'deploy/sw-blockmaster', '--timeout=120s', timeout=140)
            if wait_for('2Gi claim', lambda: placed('pool-probe'), 90):
                say('it is placed after a restart of blockmaster')
            else:
                problem('a 2Gi claim is not placed even with 10 GiB pools')
    kubectl('delete', 'pvc', 'pool-probe', '--wait=false')

def stage_pvc():
    classes(); pool()
    for fs, sc in (('ext4', 'sw-block-dynamic'), ('xfs', 'sw-block-xfs')):
        name = 'claim-' + fs
        apply([claim(name, sc, '1Gi')])
        if not wait_for(name, lambda: bound(name), 90):
            problem('%s: the claim does not bind' % fs); continue
        v = volume_of(name)
        write = 'for i in $(seq 20); do dd if=/dev/urandom of=/data/f$i bs=64k count=16 2>/dev/null; done; cd /data; sha256sum f* > sums; sync; grep " /data " /proc/mounts; cat sums | sha256sum'
        ok, secs, logs = run_pod('w-' + fs, 'n1', name, write)
        want = logs.strip().splitlines()[-1] if ok else ''
        say('%s: written by a pod on n1: %s in %.0f s, mounted as %s' % (fs, 'ok' if ok else 'FAILED', secs, ' '.join(logs.split()[2:3]) if ok else '?'))
        if not ok:
            problem('%s: the writer pod did not run' % fs); continue
        if ' %s ' % fs not in logs:
            problem('%s: the filesystem is not %s' % (fs, fs))
        read = 'cd /data; sha256sum -c sums > /tmp/r; wc -l < /tmp/r; cat sums | sha256sum'
        for node in ('n2', 'n3', 'n1'):
            ok, secs, logs = run_pod('r-%s-%s' % (fs, node), node, name, read)
            same = ok and logs.strip().splitlines()[-1] == want
            say('%s: read back on %s: %s (pod ran to its end in %.0f s)' % (fs, node, 'same' if same else 'FAILED', secs))
            if not same:
                problem('%s: read on %s failed' % (fs, node))
        t, text = all_ready([v], 90)
        say('%s: replicas %s' % (fs, text[v]) if t is not None else '%s: replicas NOT all ready after 90 s: %s' % (fs, text[v]))
        if t is None:
            problem('%s: replicas not ready' % fs)
        kubectl('delete', 'pvc', name, '--wait=false')

# ---------------- databases and their clients
PW = 'pw-of-a-throwaway-cluster'
APPS = {'mysql': dict(port=30306, sc='sw-block-xfs', fs='xfs', size='2Gi', image='mysql:8.0', mount='/var/lib/mysql',
                      args=['--innodb-flush-log-at-trx-commit=1', '--sync-binlog=1', '--innodb-buffer-pool-size=128M', '--performance-schema=OFF',
                            '--max-binlog-size=64M', '--binlog-expire-logs-seconds=1200', '--default-authentication-plugin=mysql_native_password', '--datadir=/var/lib/mysql/db'],
                      env={'MYSQL_ROOT_PASSWORD': PW, 'MYSQL_DATABASE': 'load'}, cport=3306),
        'redis': dict(port=30379, sc='sw-block-dynamic', fs='ext4', size='1Gi', image='redis:7.2-alpine', mount='/data',
                      args=['redis-server', '--appendonly', 'yes', '--appendfsync', 'always', '--save', '', '--dir', '/data'], env={}, cport=6379)}

def sts(name, a):
    return [{'apiVersion': 'v1', 'kind': 'Service', 'metadata': {'name': name}, 'spec': {'type': 'NodePort', 'selector': {'app': name}, 'ports': [{'port': a['cport'], 'nodePort': a['port']}]}},
            {'apiVersion': 'apps/v1', 'kind': 'StatefulSet', 'metadata': {'name': name},
             'spec': {'serviceName': name, 'replicas': 1, 'selector': {'matchLabels': {'app': name}},
                      'template': {'metadata': {'labels': {'app': name}},
                                   'spec': {'terminationGracePeriodSeconds': 30,
                                            'containers': [{'name': name, 'image': a['image'], 'args': a['args'], 'env': [{'name': k, 'value': v} for k, v in a['env'].items()],
                                                            'readinessProbe': {'tcpSocket': {'port': a['cport']}, 'periodSeconds': 2},
                                                            'volumeMounts': [{'name': 'd', 'mountPath': a['mount']}]}]}},
                      'volumeClaimTemplates': [{'metadata': {'name': 'd'}, 'spec': {'accessModes': ['ReadWriteOnce'], 'storageClassName': a['sc'], 'resources': {'requests': {'storage': a['size']}}}}]}}]

def pod(name):
    rc, o, e = kubectl('get', 'pod', name + '-0', '-o', 'json')
    return json.loads(o) if rc == 0 else None

def pod_ready(p):
    return bool(p) and not p['metadata'].get('deletionTimestamp') and any(c['type'] == 'Ready' and c['status'] == 'True' for c in p['status'].get('conditions', []))

class Redis:
    def __init__(self, ip, port):
        self.s = socket.create_connection((ip, port), timeout=3); self.s.settimeout(8); self.f = self.s.makefile('rb')
    def cmd(self, *a):
        self.s.sendall(b''.join([b'*%d\r\n' % len(a)] + [b'$%d\r\n%s\r\n' % (len(x), x) for x in (str(v).encode() for v in a)]))
        return self.reply()
    def reply(self):
        l = self.f.readline()
        if not l.endswith(b'\r\n'):
            raise IOError('connection closed')
        k, rest = l[:1], l[1:-2]
        if k == b'+': return rest.decode()
        if k == b'-': raise IOError(rest.decode())
        if k == b':': return int(rest)
        if k == b'$':
            n = int(rest)
            return None if n < 0 else self.f.read(n + 2)[:-2].decode()
        if k == b'*': return [self.reply() for _ in range(int(rest))]
        raise IOError('reply %r' % l)
    def close(self):
        self.s.close()

def mysql(ip, timeout=8):
    return pymysql.connect(host=ip, port=APPS['mysql']['port'], user='root', password=PW, database='load', autocommit=True,
                           connect_timeout=3, read_timeout=timeout, write_timeout=timeout)

class Load(threading.Thread):
    """Writes one row or key after the other through the NodePort of any node, and notes the time of every acknowledgement."""
    def __init__(self, app):
        super().__init__(daemon=True); self.app, self.acks, self.stop, self.last_error = app, [], False, ''
        self.log = open('%s/logs/acks-%s.txt' % (OUT, app), 'a')
    def run(self):
        i, c, k = 0, None, 0
        while not self.stop:
            i += 1
            try:
                if c is None:
                    nodes = live(); ip = IP[nodes[k % len(nodes)]]; k += 1
                    c = mysql(ip) if self.app == 'mysql' else Redis(ip, APPS['redis']['port'])
                if self.app == 'mysql':
                    with c.cursor() as cur:
                        cur.execute('INSERT INTO t(id, pad) VALUES (%s, REPEAT("x", 200))', (i,))
                elif c.cmd('SET', 'k:%d' % i, i) != 'OK':
                    raise IOError('not OK')
                now = time.time(); self.acks.append((i, now)); print(i, '%.3f' % (now - T0), file=self.log)
                time.sleep(0.03)
            except Exception as e:
                self.last_error = repr(e)[:200]
                try:
                    c.close()
                except Exception:
                    pass
                c = None; time.sleep(0.5)

    def last(self):
        return self.acks[-1][1] if self.acks else 0

    def stall(self, since):
        """The longest time without an acknowledgement from `since` on: (seconds, when it began, relative to since)."""
        prev, worst = since, (0.0, 0.0)
        for _, t in list(self.acks):
            if t < since:
                continue
            if t - prev > worst[0]:
                worst = (t - prev, prev - since)
            prev = t
        if time.time() - prev > worst[0]:
            worst = (time.time() - prev, prev - since)
        return worst

    def verify(self):
        """Every acknowledged id is read back. Returns (acknowledged, missing ids)."""
        acked = [i for i, _ in list(self.acks)]
        def f():
            n = live()[0]
            if self.app == 'mysql':
                c = mysql(IP[n], 60)
                with c.cursor() as cur:
                    cur.execute('SELECT id FROM t')
                    have = {r[0] for r in cur.fetchall()}
                c.close()
            else:
                c, have = Redis(IP[n], APPS['redis']['port']), set()
                for j in range(0, len(acked), 500):
                    part = acked[j:j + 500]
                    have |= {int(v) for v in c.cmd('MGET', *['k:%d' % i for i in part]) if v is not None}
                c.close()
            return have,
        got = wait_for('verify ' + self.app, f, 120, every=3)
        if not got:
            return len(acked), None
        return len(acked), sorted(set(acked) - got[0])

LOADS = {}
VOL = {}

def stage_db():
    classes()
    for name, a in APPS.items():
        apply(sts(name, a))
    for name in APPS:
        if not wait_for(name, lambda: pod_ready(pod(name)), 300, every=3):
            _, d, _ = kubectl('describe', 'pod', name + '-0')
            _, l, _ = kubectl('logs', name + '-0', '--tail=30')
            say(d[-1500:] + l[-1500:]); raise RuntimeError(name + ' does not become ready')
        VOL[name] = volume_of('d-%s-0' % name)
    def table():
        c = mysql(IP['n1'], 30)
        with c.cursor() as cur:
            cur.execute('CREATE TABLE IF NOT EXISTS t(id BIGINT PRIMARY KEY, pad VARCHAR(255)) ENGINE=InnoDB')
        c.close(); return True
    if not wait_for('mysql table', table, 120, every=3):
        raise RuntimeError('mysql does not answer through its NodePort')
    for name in APPS:
        LOADS[name] = Load(name); LOADS[name].start()
    time.sleep(40)
    hs = holders()
    for name in APPS:
        p, ready, text = volume_state(VOL[name], hs)
        say('%s: pod on %s, %s claim of %s, primary on %s; %d writes acknowledged in 40 s; %s' % (
            name, pod(name)['spec']['nodeName'], APPS[name]['fs'], APPS[name]['size'], p, len(LOADS[name].acks), text))
        n, missing = LOADS[name].verify()
        say('%s: %d acknowledged, missing %s' % (name, n, 'UNREADABLE' if missing is None else len(missing)))
        if not n or missing is None or missing:
            problem('%s: load or verify failed (%s)' % (name, LOADS[name].last_error))
    say('control-plane pods: ' + where())

def where():
    items = kj('get', 'pods', '-n', 'kube-system')['items']
    out = []
    for p in items:
        n = p['metadata']['name']
        for k in ('sw-blockmaster', 'sw-block-csi-controller', 'coredns'):
            if n.startswith(k) and p['status'].get('phase') == 'Running':
                out.append('%s@%s' % (k.replace('sw-block-', '').replace('sw-', ''), p['spec'].get('nodeName')))
    return ' '.join(out)

# ---------------- no two writers
class Mounts(threading.Thread):
    """Every 2 s: which nodes have each volume mounted writable (staging or pod mount)."""
    def __init__(self):
        super().__init__(daemon=True); self.stop, self.seen, self.probes = False, [], []
    def run(self):
        while not self.stop:
            held = {}
            for node in live():
                rc, o, e = on(node, "grep -E 'kubernetes.io[~/]csi' /proc/mounts", timeout=8)
                for l in o.splitlines():
                    f = l.split()
                    for app, v in VOL.items():
                        if (v in f[1] or hashlib.sha256(v.encode()).hexdigest() in f[1]) and 'rw' in f[3].split(','):
                            held.setdefault(app, {})[node] = f[1]
            for app, nodes in held.items():
                if len(nodes) > 1:
                    self.seen.append((time.time(), app, sorted(nodes)))
                    if len(self.probes) < 6:
                        for node, mp in nodes.items():
                            rc, o, e = on(node, "timeout 8 sh -c 'echo x > %s/.probe-%s && sync -f %s/.probe-%s'; echo $?" % (mp, node, mp, node), timeout=20)
                            self.probes.append('%s %s: a write and sync on %s: %s' % (app, sorted(nodes), node, 'SUCCEEDS' if o.strip() == '0' else 'fails (%s)' % (o.strip() or rc)))
            time.sleep(2)

# ---------------- filesystem check
def attachment(app):
    """The node of the pod, and the primary's target as its own arguments name it: enough to attach the volume by hand later."""
    node = pod(app)['spec']['nodeName']
    prim = volume_state(VOL[app], holders())[0]
    for d in kj('get', 'deploy', '-A', '-l', 'app=sw-blockvolume')['items']:
        spec = d['spec']['template']['spec']
        args = [x for c in spec['containers'] for x in c.get('command', []) + c.get('args', [])]
        get = lambda k: next((x.split('=', 1)[1] for x in args if x.startswith(k + '=')), '')
        if get('--volume-id') == VOL[app] and spec['nodeSelector']['kubernetes.io/hostname'] == prim:
            if PROTO == 'nvme':
                return node, (get('--nvme-subsysnqn'), IP[prim], get('--nvme-listen').rsplit(':', 1)[-1])
            return node, (get('--iscsi-iqn'), '%s:%s' % (IP[prim], get('--iscsi-listen').rsplit(':', 1)[-1]))
    raise RuntimeError('no primary of %s to attach to (primary node %s)' % (app, prim))

def fsck(apps):
    """Stop the database, attach its volume by hand on its node, replay the log by a mount, then check it read-only."""
    for app in apps:
        a = APPS[app]
        node, t = attachment(app)
        kubectl('scale', 'sts', app, '--replicas=0', must=True)
        gone = wait_for('unmounted', lambda: pod(app) is None and not [x for x in live() if on(x, "grep -q -e '%s' -e '%s' /proc/mounts" % (VOL[app], hashlib.sha256(VOL[app].encode()).hexdigest()))[0] == 0], 180, every=3)
        if not gone:
            problem('%s: not unmounted 180 s after the scale to 0' % app)
        time.sleep(8)
        if PROTO == 'nvme':
            nqn, addr, port = t
            up = "modprobe nvme-tcp; nvme connect -t tcp -a %s -s %s -n %s >/dev/null || exit 9; udevadm settle; sleep 1; d=/dev/$(nvme list-subsys -o json 2>/dev/null | python3 -c 'import json,sys\nj=json.load(sys.stdin)\nj=j[0] if isinstance(j,list) else j\nfor s in j[\"Subsystems\"]:\n    if s[\"NQN\"]==\"%s\": print(s[\"Paths\"][0][\"Name\"]+\"n1\")')" % (addr, port, nqn, nqn)
            down = "nvme disconnect -n %s >/dev/null" % nqn
        else:
            iqn, portal = t
            secret = json.loads(kubectl('get', 'secret', 'sw-block-iscsi-chap', '-o', 'json', must=True)[1])['data']
            import base64
            user, pw = (base64.b64decode(secret[k]).decode() for k in ('chapUsername', 'chapSecret'))
            n = 'iscsiadm -m node -T %s -p %s' % (iqn, portal)
            up = "%s -o new >/dev/null; %s -o update -n node.session.auth.authmethod -v CHAP; %s -o update -n node.session.auth.username -v '%s'; %s -o update -n node.session.auth.password -v '%s'; %s --login >/dev/null || exit 9; for i in $(seq 50); do d=$(readlink -f /dev/disk/by-path/ip-%s-iscsi-%s-lun-0); [ -b $d ] && break; sleep 0.2; done" % (n, n, n, user, n, pw, n, portal, iqn)
            down = "%s --logout >/dev/null; %s -o delete" % (n, n)
        check = 'xfs_repair -n $d' if a['fs'] == 'xfs' else 'e2fsck -fn $d'
        script = "%s\necho dev=$d; mkdir -p /mnt/chk && mount $d /mnt/chk && umount /mnt/chk; echo mount=$?; %s > /tmp/fsck.txt 2>&1; rc=$?; tail -12 /tmp/fsck.txt; echo check=$rc\n%s" % (up, check, down)
        rc, o, e = on(node, script, timeout=180)
        good = 'check=0' in o and 'mount=0' in o
        say('%s: %s on its %s volume, attached by hand on %s: %s' % (app, check.split()[0], a['fs'], node, 'clean' if good else 'NOT CLEAN'))
        note(o, e[-500:])
        if not good:
            problem('%s: filesystem check: %s' % (app, (o + e).strip()[-700:]))
        kubectl('scale', 'sts', app, '--replicas=1', must=True)
        if not wait_for(app, lambda: pod_ready(pod(app)), 240, every=3):
            problem('%s: not ready 240 s after the check' % app)
            say(app, 'says:', (kubectl('logs', app + '-0', '--tail=15')[1] or '')[-1500:], '| before:', (kubectl('logs', app + '-0', '--previous', '--tail=15')[1] or '')[-1500:])

# ---------------- faults
def delete_pod_now(name, ns='default'):
    return kubectl('delete', 'pod', name, '-n', ns, '--grace-period=0', '--force', '--wait=false')

def blockvolume_pod(vol, node):
    for p in kj('get', 'pods', '-n', 'kube-system', '-l', 'sw-block.seaweedfs.com/volume=' + vol)['items']:
        if p['spec'].get('nodeName') == node:
            return p['metadata']['name']
    raise RuntimeError('no blockvolume pod of %s on %s' % (vol, node))

def move_pod(app, node_wanted):
    """Before a power cut: put the database pod on a node, by hand (cordon the others, delete the pod)."""
    if pod(app)['spec']['nodeName'] == node_wanted:
        return True
    others = [n for n in NODES if n != node_wanted]
    for n in others:
        kubectl('cordon', n, must=True)
    kubectl('delete', 'pod', app + '-0', '--wait=false', must=True)
    ok = wait_for('move', lambda: pod_ready(pod(app)) and pod(app)['spec']['nodeName'] == node_wanted, 180, every=3)
    for n in others:
        kubectl('uncordon', n, must=True)
    return bool(ok)

def master_home():
    """(node, pod) of the blockmaster that decides: with three, the one whose log says that it leads."""
    pods = [p for p in kj('get', 'pods', '-n', 'kube-system', '-l', 'app=sw-blockmaster')['items'] if p['spec'].get('nodeName') not in DEAD and not p['metadata'].get('deletionTimestamp')]
    if THREE:
        def leads(p):
            return 'peers: this host leads' in kubectl('logs', '-n', 'kube-system', p['metadata']['name'], '-c', 'blockmaster', '--tail=-1')[1]
        pods = wait_for('a blockmaster that leads', lambda: [p for p in pods if leads(p)], 60) or []
        if len(pods) != 1:
            say('blockmasters that say they lead:', [p['metadata']['name'] for p in pods])
    return (pods[0]['spec']['nodeName'], pods[0]['metadata']['name']) if pods else (None, None)

def lead_from(node):
    """Three blockmasters: the one on this node decides."""
    for i in range(12):
        home, name = master_home()
        if home == node:
            return True
        # SIGKILL: one that stops in order hands over to the first of the list, and the last would never get it
        on(home, 'pkill -9 -x blockmaster'); time.sleep(20)
    return False

def attach_from(node):
    """The CSI controller that attaches volumes runs on this node."""
    def controllers():
        d = json.loads(kubectl('-n', 'kube-system', 'get', 'pods', '-l', 'app=sw-block-csi-controller', '-o', 'json')[1])
        return {p['metadata']['name']: p['spec'].get('nodeName') for p in d['items'] if not p['metadata'].get('deletionTimestamp') and pod_ready(p)}
    def leader():
        name = kubectl('-n', 'kube-system', 'get', 'lease', 'external-attacher-leader-block-csi-seaweedfs-com', '-o', 'jsonpath={.spec.holderIdentity}')[1].strip()
        return controllers().get(name), name
    want = len(controllers())
    for i in range(10):
        home, name = leader()
        if home == node:
            say('the CSI controllers are on %s, the one that attaches on %s' % (sorted(controllers().values()), node)); return True
        others = [n for n in NODES if n != node] if want == 1 else []
        for n in others: kubectl('cordon', n, must=True)
        kubectl('-n', 'kube-system', 'delete', 'pod', name, '--wait=false')
        wait_for('another attacher', lambda: leader()[0] and leader()[1] != name and len(controllers()) >= want, 120, every=3)
        for n in others: kubectl('uncordon', n, must=True)
    return False

def stage_spread(n=12):
    """Where the two CSI controllers are after a rolling restart, as an upgrade does it. One machine is cordoned: the worst case is two."""
    def nodes():
        d = json.loads(kubectl('-n', 'kube-system', 'get', 'pods', '-l', 'app=sw-block-csi-controller', '-o', 'json')[1])
        return sorted(p['spec'].get('nodeName') or '-' for p in d['items'] if not p['metadata'].get('deletionTimestamp'))
    kubectl('cordon', 'n3', must=True); same = 0
    for i in range(n):
        kubectl('-n', 'kube-system', 'rollout', 'restart', 'deploy/sw-block-csi-controller', must=True)
        kubectl('-n', 'kube-system', 'rollout', 'status', 'deploy/sw-block-csi-controller', '--timeout=180s', timeout=200, must=True)
        at = nodes(); same += len(set(at)) < 2; say('restart %d: %s' % (i + 1, at))
    kubectl('uncordon', 'n3', must=True)
    say('both on one node after %d of %d restarts' % (same, n))

def primaries_leave(node, vols):
    """Before the power cut of a machine without blockmaster: no primary on blockmaster's machine."""
    kubectl('cordon', node, must=True)
    for v in vols:
        if volume_state(v, holders())[0] == node:
            delete_pod_now(blockvolume_pod(v, node), 'kube-system')
    ok = wait_for('primaries elsewhere', lambda: all(volume_state(v, hs)[0] not in (None, node) for hs in [holders()] for v in vols), 180, every=3)
    kubectl('uncordon', node, must=True)
    return bool(ok)

def round_(fault, no, away=False):
    say('=== %s, round %d' % (fault, no))
    vols = [VOL[a] for a in APPS]
    t, text = all_ready(vols, 420)
    if t is None:
        problem('%s %d: replicas not all ready before the round: %s' % (fault, no, ' | '.join(text.values())))
    for app in APPS:
        if not wait_for('pod ready', lambda: pod_ready(pod(app)), 240, every=3) or not wait_for('acks', lambda: time.time() - LOADS[app].last() < 3, 120):
            problem('%s %d: %s is not writing before the fault (%s)' % (fault, no, app, LOADS[app].last_error))
    hs = holders()
    prim = {a: volume_state(VOL[a], hs)[0] for a in APPS}
    target = prim['mysql'] or prim['redis']
    if fault == 'drain':
        # round 1: a node without blockmaster, which the chart keeps on one node; round 2: that node, back after 120 s, as after a short maintenance
        home = master_home()[0]
        target = home if no == 2 else next((prim[a] for a in APPS if prim[a] and prim[a] != home), [n for n in NODES if n != home][0])
        say('blockmaster is on %s, the drain takes %s' % (home, target))
    if fault == 'cut':
        # round 1: the database is on the node that goes; round 2: on another one
        if away:
            home = master_home()[0]
            if not primaries_leave(home, vols):
                problem('cutaway %d: a primary is still on %s' % (no, home))
            hs = holders(); target = volume_state(VOL['mysql'], hs)[0]
            say('blockmaster is on %s, the power goes at %s' % (home, target))
            for a in APPS:   # the filesystems did not survive the move: new pods
                kubectl('delete', 'pod', a + '-0', '--wait=false', must=True)
            time.sleep(5)
            for a in APPS:
                wait_for('pod ready', lambda: pod_ready(pod(a)), 240, every=3)
        want = target if no == (2 if THREE else 1) else [n for n in NODES if n != target][-1]
        if not move_pod('mysql', want):
            say('could not move mysql to', want)
        if not HANDS and not move_pod('redis', want):   # both filesystems meet the same
            say('could not move redis to', want)
        time.sleep(15)
        all_ready(vols, 180)
        hs = holders(); prim = {a: volume_state(VOL[a], hs)[0] for a in APPS}; target = prim['mysql'] or prim['redis']
    if fault == 'cut' and THREE and not away:
        if not lead_from(target):
            problem('cut %d: no blockmaster leads on %s' % (no, target))
        hs = holders(); prim = {a: volume_state(VOL[a], hs)[0] for a in APPS}
        say('the blockmaster that decides is on %s, where the power goes' % master_home()[0])
    if fault == 'cut' and CTL and not attach_from(target):
        problem('cut %d: the CSI controller that attaches is not on %s' % (no, target))
    pods = {a: pod(a)['spec']['nodeName'] for a in APPS}
    uids = {a: pod(a)['metadata']['uid'] for a in APPS}
    say('before: primary %s; database pods %s; %s' % (prim, pods, where()))
    if fault != 'master' and not target:
        problem('%s %d: no primary found' % (fault, no)); return
    for n in live():
        on(n, 'dmesg -C')
    mounts = Mounts(); mounts.start()
    r = {'fault': '%s %d' % (fault, no), 'target': target if fault != 'master' else 'blockmaster', 'actions': []}
    tf = time.time()
    extra = None
    if fault == 'kill':
        names = [blockvolume_pod(VOL[a], target) for a in APPS if prim[a] == target]
        for n in names:
            delete_pod_now(n, 'kube-system')
        say('killed the primary pods on %s: %s' % (target, [n[-14:] for n in names]))
    elif fault == 'master':
        home, name = master_home()
        delete_pod_now(name, 'kube-system')
        say('killed blockmaster')
    elif fault == 'drain':
        def drain():
            rc, o, e = kubectl('drain', target, '--ignore-daemonsets', '--delete-emptydir-data', '--force', '--timeout=200s', timeout=230)
            say('kubectl drain %s: rc=%d after %.0f s %s' % (target, rc, time.time() - tf, '' if rc == 0 else e.strip()[-400:]))
            r['actions'].append('drain rc=%d %.0fs' % (rc, time.time() - tf))
            if no == 2:
                time.sleep(max(tf + 120 - time.time(), 0)); kubectl('uncordon', target); say('uncordoned', target); r['actions'].append('uncordoned at %.0fs' % (time.time() - tf))
        extra = threading.Thread(target=drain, daemon=True); extra.start()
    elif fault == 'cut':
        on(target, 'sync -f /')  # the images and the files of k3s; the volumes are on another disk
        rc, o, e = sh(VM + ['cut', target], timeout=30); DEAD.add(target)
        if API[0] == target:
            API[0] = live()[0]
        say(o.strip())
        if CTL and pods['mysql'] != target:   # the next pod has to go to another node, so the volume has to be attached there
            kubectl('cordon', pods['mysql'], must=True); r['actions'].append('cordoned ' + pods['mysql']); say('cordoned', pods['mysql'])

    if FORCE:
        time.sleep(3)
        for a in APPS:
            delete_pod_now(a + '-0')
        r['actions'].append('force-deleted both at 3s'); say('force-deleted the pods of both databases')

    # wait until both write again; act as an operator would if they do not
    acted, moved, notready, out_of_service = {}, {}, None, False
    end = tf + (780 if fault == 'cut' and HANDS else 1000 if fault == 'cut' else 540)
    min_watch = tf + {'master': 45, 'kill': 45, 'drain': 60, 'cut': 90}[fault]
    while time.time() < end:
        time.sleep(3)
        now = time.time()
        flowing = {a: now - LOADS[a].last() < 3 and LOADS[a].last() - tf > 5 for a in APPS}
        stalled = {a: now - LOADS[a].last() > 5 for a in APPS}
        if fault == 'cut':
            rc, o, e = kubectl('get', 'node', target, '--no-headers')
            if 'NotReady' in o and notready is None:
                notready = now - tf; say('node %s is NotReady %.0f s after the cut' % (target, notready))
        for a in APPS:
            p = pod(a)
            if p and p['metadata']['uid'] != uids[a] and pod_ready(p) and a not in moved:
                moved[a] = (now - tf, p['spec']['nodeName']); say('%s: a new pod is Ready on %s, %.0f s after the fault' % (a, moved[a][1], moved[a][0]))
        if now > min_watch and all(flowing.values()) and all(time.time() - LOADS[a].last() < 3 for a in APPS):
            hs_now = holders()
            if fault != 'cut' or all(volume_state(VOL[a], hs_now)[0] for a in APPS):
                break
        # a database on the dead node: Kubernetes evicts after 300 s, and a StatefulSet pod then stays Terminating
        if fault == 'cut' and not out_of_service and now - tf > 360 and any(pods[a] == target for a in APPS):
            for a in APPS:
                if pods[a] == target:
                    p = pod(a)
                    say('%s-0 at %.0f s: node %s, %s' % (a, now - tf, p and p['spec']['nodeName'], 'Terminating' if p and p['metadata'].get('deletionTimestamp') else 'not deleted'))
            kubectl('taint', 'node', target, 'node.kubernetes.io/out-of-service=nodeshutdown:NoExecute', '--overwrite')
            out_of_service = True; r['actions'].append('out-of-service taint at %.0fs' % (now - tf)); say('operator: out-of-service taint on', target)
        # a database on a live node that does not write again by itself for 180 s: the operator deletes its pod
        for a in APPS:
            if HANDS and stalled[a] and now - tf > 180 and a not in acted and pods[a] not in DEAD:
                p = pod(a)
                if p and p['metadata']['uid'] == uids[a]:
                    _, l, _ = kubectl('logs', a + '-0', '--tail=8')
                    st = p['status'].get('containerStatuses', [{}])[0]
                    say('%s: no write for %.0f s (ready=%s restarts=%s); its log ends: %s' % (a, now - LOADS[a].last(), st.get('ready'), st.get('restartCount'), l.strip()[-400:].replace('\n', ' / ')))
                    kubectl('delete', 'pod', a + '-0', '--wait=false')
                    acted[a] = now - tf; r['actions'].append('deleted %s pod at %.0fs' % (a, now - tf)); say('operator: deleted pod %s-0' % a)
        # still nothing long after that: force it
        for a in [x for x in acted if x in APPS]:
            p = pod(a)
            if stalled[a] and now - tf - acted[a] > 120 and p and p['metadata']['uid'] == uids[a] and a + '!' not in acted:
                _, d, _ = kubectl('describe', 'pod', a + '-0')
                say('%s-0 is still the old pod 120 s after its delete: %s' % (a, d[-700:]))
                delete_pod_now(a + '-0'); acted[a + '!'] = now - tf; r['actions'].append('force-deleted %s at %.0fs' % (a, now - tf))
    recovered = all(time.time() - LOADS[a].last() < 5 for a in APPS)
    if extra:
        extra.join(timeout=240)
    for a in APPS:
        s, at = LOADS[a].stall(tf)
        r[a] = '%.1fs' % s
        say('%s: longest time without an acknowledged write %.1f s (from +%.0f s)%s' % (a, s, at, '' if time.time() - LOADS[a].last() < 5 else ', STILL not writing: ' + LOADS[a].last_error))
    hs = holders()
    after = {a: volume_state(VOL[a], hs) for a in APPS}
    say('after: primary %s; %s' % ({a: after[a][0] for a in APPS}, ' | '.join(after[a][2] for a in APPS)))
    r['pod'] = ' '.join('%s>%s %.0fs' % (a, moved[a][1], moved[a][0]) for a in moved) or '-'
    if not recovered:
        problem('%s %d: writes did not come back within %.0f s' % (fault, no, time.time() - tf))
        _, d, _ = kubectl('describe', 'pod', 'mysql-0'); note(d)
        _, d, _ = kubectl('describe', 'pod', 'redis-0'); note(d)
        for a in APPS:
            _, l, _ = kubectl('logs', a + '-0', '--tail=40'); note(a, l)
    # put things back and time the replicas
    tb = time.time()
    if fault == 'drain':
        kubectl('uncordon', target, must=True)
    if fault == 'cut':
        if CTL:
            kubectl('uncordon', pods['mysql'])
        rc, o, e = sh(VM + ['boot', target], timeout=150)
        say(o.strip().splitlines()[0] if o.strip() else e.strip()[-300:])
        DEAD.discard(target)
        if not wait_for('node ready', lambda: ' Ready' in kubectl('get', 'node', target, '--no-headers')[1], 180):
            problem('%s %d: %s is not Ready 180 s after boot' % (fault, no, target))
        if out_of_service:
            kubectl('taint', 'node', target, 'node.kubernetes.io/out-of-service-')
    t, text = all_ready(vols, 420)
    r['replicas'] = 'all ready %.0fs' % (time.time() - tb) if t is not None else 'NOT all ready in 420s'
    say('replicas: %s %s' % (r['replicas'], ' | '.join(text.values())))
    if t is None:
        problem('%s %d: replicas: %s' % (fault, no, ' | '.join(text.values())))
    time.sleep(20)
    mounts.stop = True; mounts.join(timeout=60)
    for a in APPS:
        n, missing = LOADS[a].verify()
        r[a] += ' %d/%s lost' % (n, '?' if missing is None else len(missing))
        say('%s: %d acknowledged writes, missing %s' % (a, n, 'UNREADABLE' if missing is None else '%d %s' % (len(missing), missing[:10])))
        if missing is None or missing:
            problem('%s %d: %s: acknowledged writes lost or unreadable: %s' % (fault, no, a, missing and (len(missing), missing[:20])))
    if mounts.seen:
        first, app, nodes = mounts.seen[0]
        r['mounts'] = 'TWO'
        problem('%s %d: %s mounted writable on %s at once, +%.0f s to +%.0f s; %s' % (fault, no, app, nodes, first - tf, mounts.seen[-1][0] - tf, '; '.join(mounts.probes[:6])))
    else:
        r['mounts'] = 'one'
        say('mounts: never two nodes with a volume writable')
    for n in live():
        rc, o, e = on(n, "dmesg | grep -E 'XFS.*(rror|hutdown|orrupt)|EXT4-fs (error|warning)|Buffer I/O error|blk_update_request|I/O error, dev|nvme.*(reconnect|removing)|connection.*error' | cut -c1-170")
        if o.strip():
            lines = o.strip().splitlines()
            say('dmesg %s: %d lines about I/O or filesystems, first: %s' % (n, len(lines), lines[0][15:]))
            note('dmesg', n, o)
    try:
        before = len(PROBLEMS)
        fsck(list(APPS))
        r['fsck'] = 'clean' if len(PROBLEMS) == before else 'see below'
    except Exception as e:
        r['fsck'] = 'not run'
        problem('%s %d: filesystem check could not run: %r' % (fault, no, e))
        for a in APPS:
            kubectl('scale', 'sts', a, '--replicas=1')
    RESULTS.append(r)
    say('row: ' + json.dumps(r))

rc = 0
try:
    for stage in [x for x in sys.argv[1:] if x not in ("heal", "three", "hands", "force", "ctl")]:
        if stage == 'pvc':
            say('== step 3: claims'); stage_pvc()
        elif stage == 'db':
            say('== step 4: databases'); stage_db()
        elif stage == 'spread':
            say('== two CSI controllers after restarts of their Deployment'); stage_spread()
        else:
            for no in (1,) if CTL else (1, 2):
                if time.time() - T0 > 1900 and stage.startswith('cut') and no == 2 or time.time() - T0 > 2300:
                    say('no time for %s round %d' % (stage, no)); break
                say('== step 5: %s %d' % (stage, no)); round_(stage.replace('away', ''), no, stage == 'cutaway')
except Exception:
    problem('the script stopped: ' + traceback.format_exc()[-1800:])
for l in LOADS.values():
    l.stop = True
if RESULTS:
    say('== table (%s): fault | node | mysql longest stall, acknowledged/lost | redis the same | new pod | replicas | mounts | fsck | operator' % PROTO)
    for r in RESULTS:
        say(' | '.join([r['fault'], str(r['target']), r.get('mysql', '-'), r.get('redis', '-'), r.get('pod', '-'), r.get('replicas', '-'), r.get('mounts', '-'), r.get('fsck', '-'), ', '.join(r['actions']) or 'none']))
say('== problems: %d' % len(PROBLEMS))
for p in PROBLEMS:
    say('  -', p[:600])
sys.exit(1 if PROBLEMS else 0)
PY
