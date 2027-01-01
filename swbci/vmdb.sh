#!/bin/bash
# vmdb.sh <mysql|redis-always|redis-everysec> <el7|el9|all> <scene...> [bin=head|base|<name>] [wt=1] [secs=300] [local=1]
# A database in a virtual machine, its data directory on the XFS of a volume with three replicas (sync-quorum), and faults. Only on one of GitHub's machines.
# Targets: el7 (4.19) by iSCSI; el9 (5.14) by iSCSI and by NVMe/TCP. "all" runs the three side by side. Heartbeats and freshness window are the defaults.
# Each replica has a network namespace of its own on a second bridge, so a "machine" can be cut off. Every volume has one fixed address (DNAT, as a Service)
# that is turned to the primary. The load runs on the host and notes every commit or acknowledged write outside the guest; after the fault each one is looked up.
#   a  load for <secs> (local=1: then the same on the guest's local disk)      b  kill -9 the primary        c  the primary's machine is gone for good
#   g  both replicas that are not primary are away 60 s (no quorum)
#   bin=x,y: the scenes take x and y in turn
#   d  a replica that is not primary is away 60 s                               e  the guest loses power      f  the primary's network is cut for 60 s
#   python3 tools/gha.py run <name> <worktree> base=<master> also=through:<worktree> add=<vm.sh> add=tools/gha/vmdb.sh "sh script=vmdb.sh bins=1 minutes=45 args='mysql all b c'"
[ "${GITHUB_ACTIONS:-}" = true ] || { echo "only on one of GitHub's machines"; exit 1; }
[ "$(cat /sys/class/dmi/id/sys_vendor)" = "Microsoft Corporation" ] || { echo "not one of the machines this runs on (vendor $(cat /sys/class/dmi/id/sys_vendor)); push again"; exit 1; }
sudo apt-get -qq update > /dev/null 2>&1; sudo apt-get -qq -y install --no-install-recommends socat python3-pymysql > /dev/null 2>&1 || { echo "apt-get failed"; exit 1; }
exec sudo env GITHUB_ACTIONS=true OUT="${OUT:-$PWD/out}" V=/tmp/swbvm USER=root python3 -u - "$@" <<'PY'
import gzip, json, os, shutil, socket, subprocess, sys, threading, time, traceback, urllib.request
import pymysql
args = [a for a in sys.argv[1:] if '=' not in a]
kw = dict(a.split('=', 1) for a in sys.argv[1:] if '=' in a)
DB, KERNEL, SCENES = args[0], args[1], args[2:]
BIN, WT, SECS, LOCAL = kw.get('bin', 'head'), int(kw.get('wt', 0)), int(kw.get('secs', 300)), int(kw.get('local', 0))
MYSQL = DB == 'mysql'
assert DB in ('mysql', 'redis-always', 'redis-everysec') and KERNEL in ('el7', 'el9', 'all') and SCENES
B, OUT, H = os.path.abspath('bin-' + BIN.split(',')[0]), os.path.abspath(os.environ['OUT']), '192.168.77.1'
TOP = os.path.abspath('run')
USER, SECRET, PW = 'somebody', 'a-secret-of-16-or-more', 'pw-of-a-throwaway-guest'
SIZE = 2 << 30
#        volume: (guest, protocol, fixed port, name)
ALL = {1: ('a', 'iscsi', 3261, 'el7-iscsi'), 2: ('b', 'iscsi', 3262, 'el9-iscsi'), 3: ('b', 'nvme', 4420, 'el9-nvme')}
VOLS = {k: v for k, v in ALL.items() if KERNEL == 'all' or v[3].startswith(KERNEL)}
GUESTS = sorted({v[0] for v in VOLS.values()})
KOF, MEM = {'a': 'el7', 'b': 'el9'}, {'a': '2560', 'b': '4096'}
t00, pr, problems = time.time(), {}, []
def say(*a): print('%6.1f ' % (time.time() - t00) + ' '.join(str(x) for x in a), flush=True)

GUEST = r'''
import glob, json, os, subprocess, sys, time
def sh(c, ok=True, t=600):
    r = subprocess.run(['bash', '-c', c], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, universal_newlines=True, timeout=t)
    if ok and r.returncode: raise SystemExit('%s: rc=%d %s' % (c, r.returncode, r.stdout[-900:]))
    return r.stdout.strip()
cmd, T, proto, port, v = sys.argv[1:6]; rest = sys.argv[6:]
H, mnt, lg = '192.168.77.1', '/mnt/' + T, '/var/log/db-' + T
iqn, nqn = 'iqn.2026-01.io.example:v' + v, 'nqn.2026-01.io.example:v' + v
def device():
    if proto == 'local': return '/dev/vdb'
    if proto == 'iscsi':
        p = '/dev/disk/by-path/ip-%s:%s-iscsi-%s-lun-0' % (H, port, iqn)
        return os.path.realpath(p) if os.path.exists(p) else None
    for c in os.listdir('/sys/class/nvme') if os.path.isdir('/sys/class/nvme') else []:
        if open('/sys/class/nvme/%s/subsysnqn' % c).read().strip() == nqn:
            for d in glob.glob('/dev/%sn*' % c): return d
def maria(): return 'MariaDB' in sh('/usr/libexec/mysqld --version')
def cnf():
    return """[mysqld]
datadir=%s/mysql
socket=%s/sock
pid-file=%s/pid
log-error=%s/mysqld.log
user=mysql
port=%s
bind-address=0.0.0.0
skip-name-resolve
server-id=1
log-bin=%s/mysql/binlog
sync_binlog=1
innodb_flush_log_at_trx_commit=1
innodb_flush_method=O_DIRECT
innodb_buffer_pool_size=256M
init-file=%s/init.sql
""" % (mnt, lg, lg, lg, rest[1], mnt, lg) + ('' if maria() else 'mysqlx=0\n')
def start(db, dport):
    if db == 'mysql':
        sh('chown -R mysql:mysql %s; setsid nohup /usr/libexec/mysqld --defaults-file=%s/my.cnf > %s/out 2>&1 < /dev/null &' % (lg, lg, lg))
    else:
        sh("redis-server --dir %s/redis --appendonly yes --appendfsync %s --save '' --bind 0.0.0.0 --protected-mode no --port %s --daemonize yes --pidfile %s/pid --logfile %s/redis.log" % (mnt, db.split('-')[1], dport, lg, lg))
if cmd == 'attach':
    if proto == 'iscsi':
        sh('modprobe iscsi_tcp && systemctl start iscsid')
        n = 'iscsiadm -m node -T %s -p %s:%s' % (iqn, H, port)
        sh(n + ' -o new')
        for k, x in (('node.startup', 'manual'), ('node.session.auth.authmethod', 'CHAP'), ('node.session.auth.username', rest[0]), ('node.session.auth.password', rest[1])): sh("%s -o update -n %s -v %s" % (n, k, x))
        sh(n + ' --login', t=120)
    elif proto == 'nvme':
        sh('modprobe nvme-tcp && nvme connect -t tcp -a %s -s %s -n %s --reconnect-delay=2 --ctrl-loss-tmo=600' % (H, port, nqn), t=120)
    for i in range(600):
        if device(): break
        time.sleep(0.1)
    d = device() or sys.exit('no disk appears')
    sh('sync'); print('%s %s' % (proto, d))
elif cmd == 'mkfs':
    sh('mkfs.xfs -q -f %s' % device()); sh('mkdir -p %s && mount %s %s' % (mnt, device(), mnt)); print('xfs')
elif cmd == 'mount':
    sh('mkdir -p %s && mount %s %s' % (mnt, device(), mnt), t=600); print('mounted')
elif cmd == 'umount':
    sh('umount %s' % mnt); print('umounted')
elif cmd == 'initdb':
    db, dport = rest[0], rest[1]
    sh('rm -rf %s; mkdir -p %s' % (lg, lg))
    if db == 'mysql':
        m = maria()
        open(lg + '/my.cnf', 'w').write(cnf())
        u = ("GRANT ALL ON *.* TO 'b'@'%%' IDENTIFIED BY '%s';\nFLUSH PRIVILEGES;\n" if m else "CREATE USER IF NOT EXISTS 'b'@'%%' IDENTIFIED WITH mysql_native_password BY '%s';\nGRANT ALL ON *.* TO 'b'@'%%';\n") % rest[2]
        open(lg + '/init.sql', 'w').write(u)
        sh('mkdir -p %s/mysql && chown -R mysql:mysql %s/mysql %s' % (mnt, mnt, lg))
        if m: sh('mysql_install_db --defaults-file=%s/my.cnf --user=mysql > %s/install.log 2>&1' % (lg, lg))
        else: sh('/usr/libexec/mysqld --defaults-file=%s/my.cnf --initialize-insecure > %s/install.log 2>&1' % (lg, lg))
    else: sh('mkdir -p %s/redis' % mnt)
    start(db, dport); sh('sync'); print('started')
elif cmd == 'start':
    start(rest[0], rest[1]); print('started')
elif cmd == 'kill':
    pat = 'db-%s/my[.]cnf' % T if rest[0] == 'mysql' else 'redis-server.*:%s[%s]' % (rest[1][:-1], rest[1][-1])
    sh("pkill -9 -f '%s'" % pat, ok=False)
    for i in range(600):
        if not sh("pgrep -f '%s'" % pat, ok=False): break
        time.sleep(0.1)
    else: sys.exit('the database does not die: ' + sh("ps -o pid,stat,wchan:30,args -p $(pgrep -f '%s' | head -1)" % pat, ok=False))
    print('killed')
elif cmd == 'health':
    flags = [l.split()[3].split(',')[0] for l in open('/proc/mounts') if l.split()[1] == mnt]
    w = subprocess.run(['bash', '-c', 'timeout 60 dd if=/dev/zero of=%s/.probe bs=4k count=1 oflag=direct conv=fsync' % mnt], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, universal_newlines=True)
    bad = sh("dmesg | grep -i -E 'shutting down|has been shut down|log I/O error|metadata I/O error|writeback error|lost async page write|Buffer I/O error|filesystem read-only|I/O error, dev|blk_update_request' | tail -n 5", ok=False)
    alive = sh("pgrep -f '%s' | head -1" % ('db-%s/my[.]cnf' % T if rest[0] == 'mysql' else 'redis-server.*:%s[%s]' % (rest[1][:-1], rest[1][-1])), ok=False)
    print(json.dumps({'mount': flags[0] if flags else 'none', 'write': w.returncode, 'alive': bool(alive), 'dmesg': bad[-700:]}))
elif cmd == 'recheck':
    sh('umount %s' % mnt); sh('echo 3 > /proc/sys/vm/drop_caches')
    rc = sh('xfs_repair -n %s > %s/repair.log 2>&1; echo $?' % (device(), lg), t=900)
    sh('mount %s %s' % (device(), mnt)); print(rc)
elif cmd == 'log':
    print(sh('tail -n 400 %s/*.log 2>/dev/null' % lg, ok=False))
elif cmd == 'stuck':
    print(sh("for p in $(ps -eo pid,stat | awk '$2 ~ /^D/ {print $1}'); do echo \"== $p $(cat /proc/$p/comm)\"; cat /proc/$p/stack; done 2>/dev/null | head -n 120; dmesg | tail -n 60", ok=False))
elif cmd == 'bench':
    print(sh("timeout 200 redis-benchmark -p %s -t set -n 100000 -c 50 -d 200 -r 100000 -q 2>&1 | tr '\\r' '\\n' | grep 'requests per second' | tail -n 1" % rest[0], ok=False))
'''

def run(c, t=600):
    try:
        r = subprocess.run(c, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors='replace', timeout=t)
        return r.returncode, r.stdout.strip()
    except subprocess.TimeoutExpired: return 124, 'no answer in %d s' % t
def vm(*a, t=600): return run(['bash', 'swbci/vm.sh', *a], t)
def root(*c):
    rc, text = run(list(c), 60)
    if rc: raise RuntimeError('%s: %s' % (' '.join(c), text[-300:]))
    return text
def sh(c): return root('bash', '-c', c)
class Fail(Exception): pass
def guest(k, what, *a, t=600, port=None, proto=None, name=None):
    n, pro, fixed, _ = VOLS[k]
    c = 'timeout %d python3 /root/g.py %s %s %s %d %d %s' % (t, what, name or 'v%d' % k, proto or pro, port or fixed, k, ' '.join("'%s'" % x for x in a))
    rc, text = vm('ssh', n, c, t=t + 30)
    if rc: raise Fail('%s %s: rc=%d %s' % (VOLS[k][3], what, rc, ' '.join(text.split())[-600:]))
    return text
def par(f, keys=None):
    """f(k) for all volumes at once"""
    out, err = {}, {}
    def one(k):
        try: out[k] = f(k)
        except Exception as e: err[k] = '%s' % e; out[k] = None; traceback.print_exc()
    ts = [threading.Thread(target=one, args=(k,)) for k in (keys or VOLS)]
    for t in ts: t.start()
    for t in ts: t.join()
    for k, e in err.items(): say('ERROR %s: %s' % (VOLS[k][3], e[-700:]))
    return out

# ---- the replicas: one network namespace each on the bridge swbn; the master stays on loopback (a plaintext listener must) and is reached through socat
def ip(k, i): return '192.168.78.%d' % (k * 10 + i)
def ns(k, i): return 'n%d%d' % (k, i)
def network():
    sh('ip link add swbn type bridge && ip addr add 192.168.78.1/24 dev swbn && ip link set swbn up')
    sh('sysctl -qw net.ipv4.ip_forward=1; iptables -w -I FORWARD -i swbn -j ACCEPT; iptables -w -I FORWARD -o swbn -j ACCEPT')
    spawn('fwd', ['socat', 'TCP-LISTEN:9334,bind=192.168.78.1,fork,reuseaddr', 'TCP:127.0.0.1:9333'], '/tmp')
    for k in VOLS:
        for i in (1, 2, 3):
            n = ns(k, i)
            sh('ip netns add {n} && ip link add h{n} type veth peer name eth0 netns {n} && ip link set h{n} master swbn up && ip -n {n} addr add {a}/24 dev eth0 && ip -n {n} link set eth0 up && ip -n {n} link set lo up && ip -n {n} route add default via 192.168.78.1'.format(n=n, a=ip(k, i)))
            spawn('fwd-' + n, ['ip', 'netns', 'exec', n, 'socat', 'TCP-LISTEN:9333,bind=127.0.0.1,fork,reuseaddr', 'TCP:192.168.78.1:9334,connect-timeout=3'], '/tmp')
def link(k, i, up): root('ip', 'link', 'set', 'h' + ns(k, i), 'up' if up else 'down')
def spawn(name, argv, d): pr[name] = subprocess.Popen(argv, stdout=open('%s/%s.log' % (d, name), 'ab'), stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, cwd=d)
D = None
def replica(k, i):
    n, a, proto = 'v%ds%d' % (k, i), ip(k, i), VOLS[k][1]
    for x in ('store', 'locks'): os.makedirs('%s/%s/%s' % (D, n, x), mode=0o700, exist_ok=True)
    f = (['--iscsi-listen', a + ':3260', '--iscsi-iqn', 'iqn.2026-01.io.example:v%d' % k, '--allow-external-iscsi-bind', '--iscsi-chap-username', USER, '--iscsi-chap-secret', SECRET] if proto == 'iscsi' else
         ['--nvme-listen', a + ':4420', '--nvme-subsysnqn', 'nqn.2026-01.io.example:v%d' % k, '--allow-external-nvme-bind'])
    if WT: f.append('--write-through')
    spawn(n, ['ip', 'netns', 'exec', ns(k, i), B + '/blockvolume', '--volume-lock-dir-test-only', '%s/%s/locks' % (D, n), '--master', '127.0.0.1:9333', '--server-id', n, '--volume-id', 'v%d' % k, '--replica-id', 'r%d' % i,
              '--data-addr', a + ':9000', '--ctrl-addr', a + ':9001', '--status-addr', a + ':9002', '--allow-external-status-bind', '--durable-root', '%s/%s/store' % (D, n), '--durable-impl', 'walstore',
              '--durable-blocks', str(SIZE // 4096), '--durable-blocksize', '4096', '--t1-readiness', '--replication-ack', 'sync-quorum', '--recovery-mode', 'dual-lane', *f], D)
def cluster():
    spec = 'nodes:\n' + ''.join('  - {server_id: v%ds%d, data_addr: "%s:9000", ctrl_addr: "%s:9001"}\n' % (k, i, ip(k, i), ip(k, i)) for k in VOLS for i in (1, 2, 3)) + 'volumes:\n'
    for k in VOLS:
        spec += '  - id: v%d\n    size_bytes: %d\n    replication_factor: 3\n    placements:\n' % (k, SIZE) + ''.join('      - {server_id: v%ds%d, replica_id: r%d}\n' % (k, i, i) for i in (1, 2, 3))
    open(D + '/spec.yaml', 'w').write(spec)
    spawn('m', [B + '/blockmaster', '--authority-store', D + '/m', '--lifecycle-store', D + '/l', '--listen', '127.0.0.1:9333', '--cluster-spec', D + '/spec.yaml', '--expected-slots-per-volume', '3',
                '--lifecycle-product-loop-interval', '100ms', '--launcher-replication-ack', 'sync-quorum'], D)
    time.sleep(1)
    for k in VOLS:
        for i in (1, 2, 3): replica(k, i)
def stop(name, sig=9):
    p = pr.pop(name, None)
    if p: p.send_signal(sig); p.wait()
def get(k, i, path):
    try: return json.load(urllib.request.urlopen('http://%s:9002%s?volume=v%d' % (ip(k, i), path, k), timeout=1))
    except (OSError, ValueError): return None
def role(k):
    best = (0, 0)
    for i in (1, 2, 3):
        s = get(k, i, '/status') if 'v%ds%d' % (k, i) in pr else None
        if s and s.get('Healthy') and s.get('AuthorityRole') == 'primary': best = max(best, (s['Epoch'], i))
    return best
def whole(k):
    p = cur.get(k, (0, 0))[1]
    s = {x['ReplicaID']: x['State'] for x in (p and get(k, p, '/status/peers') or {}).get('Peers') or []}
    return p if len(s) == 2 and all(x == 'healthy' for x in s.values()) else 0
to, cur, changes, watching = {}, {}, [], [False]
def turn(k, i):
    """the fixed address of volume k goes to replica i"""
    rule = lambda i: '-i swb0 -p tcp -d %s --dport %d -j DNAT --to-destination %s:%d' % (H, VOLS[k][2], ip(k, i), 3260 if VOLS[k][1] == 'iscsi' else 4420)
    sh('iptables -w -t nat -I PREROUTING ' + rule(i) + (' && iptables -w -t nat -D PREROUTING ' + rule(to[k]) if k in to else ''))
    to[k] = i
def watch(k):
    while watching[0]:
        e, i = role(k)
        if e > cur.get(k, (0, 0))[0]:
            turn(k, i); cur[k] = (e, i); changes.append((time.time(), k, e, i))
        time.sleep(0.1)
def wait(f, secs, step=0.2):
    end = time.time() + secs
    while time.time() < end:
        v = f()
        if v: return v
        time.sleep(step)
    return f()

# ---- the load, on the host: what it has noted does not depend on the guest
def recv_line(s, buf):
    while b'\r\n' not in buf[0]:
        x = s.recv(65536)
        if not x: raise OSError('the server closed the connection')
        buf[0] += x
    l, buf[0] = buf[0].split(b'\r\n', 1)
    return l
def recv_n(s, buf, n):
    while len(buf[0]) < n + 2:
        x = s.recv(65536)
        if not x: raise OSError('the server closed the connection')
        buf[0] += x
    v, buf[0] = buf[0][:n], buf[0][n + 2:]
    return v
def resp(*a): return b''.join([b'*%d\r\n' % len(a)] + [b'$%d\r\n%s\r\n' % (len(x), x) for x in (str(y).encode() if not isinstance(y, bytes) else y for y in a)])
class Redis:
    def __init__(s, addr, timeout=900):
        s.s = socket.create_connection(addr, timeout=5); s.s.settimeout(timeout); s.buf = [b'']
    def call(s, *a):
        s.s.sendall(resp(*a)); return s.read()
    def read(s):
        l = recv_line(s.s, s.buf)
        if l[:1] == b'-': raise OSError(l[1:200].decode(errors='replace'))
        if l[:1] == b'$': n = int(l[1:]); return None if n < 0 else recv_n(s.s, s.buf, n)
        if l[:1] == b'*': return [s.read() for _ in range(int(l[1:]))]
        return l[1:]
    def sock(s): return s.s
    def close(s): s.s.close()
def mysql(addr, db='b', timeout=900): return pymysql.connect(host=addr[0], port=addr[1], user='b', password=PW, database=db, connect_timeout=5, read_timeout=timeout, write_timeout=timeout)
def value(n): return ('%d:' % n).ljust(200, 'x').encode()
class Load:
    def __init__(s, addr, threads, rate=0, keys=0, first=0):
        s.addr, s.rate, s.keys, s.n, s.first = addr, rate, keys, threads, first
        s.acked, s.lat, s.err, s.quit, s.conns = [], [], [], False, [None] * threads
        s.ts = [threading.Thread(target=s.work, args=(w,), daemon=True) for w in range(threads)]
        s.t0 = time.time()
        for t in s.ts: t.start()
    def work(s, w):
        seq, due = 0, time.time()
        while not s.quit:
            try:
                c = s.conns[w]
                if c is None: c = s.conns[w] = mysql(s.addr) if MYSQL else Redis(s.addr)
                seq += 1; n = s.first + (w + 1) * 10**9 + seq; t = time.time()
                if MYSQL:
                    a, b = 1 + n * 7919 % 1000, 1 + (n * 104729 + 17) % 1000
                    if a == b: b = 1 + b % 1000
                    with c.cursor() as q:
                        q.execute('INSERT INTO ledger VALUES (%s,%s,%s,%s)', (n, a, b, 'x' * 200))
                        for i, d in sorted(((a, -1), (b, 1))): q.execute('UPDATE acc SET bal=bal+%s WHERE id=%s', (d, i))
                    c.commit()
                else:
                    r = c.call('SET', 'k:%d' % (n % s.keys if s.keys else n), value(n))
                    if r != b'OK': raise OSError('SET: %r' % r)
                t1 = time.time(); s.acked.append((n, t1)); s.lat.append(t1 - t)
            except Exception as e:
                if s.quit: break
                s.err.append((time.time(), ('%s: %s' % (type(e).__name__, e))[:160]))
                s.drop(w); time.sleep(0.5)
            if s.rate:
                due = max(due + s.n / s.rate, time.time() - 1); time.sleep(max(0, due - time.time()))
    def drop(s, w):
        c, s.conns[w] = s.conns[w], None
        try:
            x = c._sock if MYSQL else c.s
            x.shutdown(socket.SHUT_RDWR); x.close()
        except Exception: pass
    def stop(s, hard=False):
        """returns the number of clients that still wait for an answer"""
        s.quit = True
        if hard:
            for w in range(s.n): s.drop(w)
        end = time.time() + 60
        for t in s.ts: t.join(max(0, end - time.time()))
        stuck = sum(t.is_alive() for t in s.ts)
        for w in range(s.n): s.drop(w)
        return stuck
    def gap(s, a, b):
        """the longest time between a and b in which nothing was acknowledged, and what follows the last one"""
        ts = sorted(t for _, t in s.acked)
        prev = max([t for t in ts if t < a] or [a]); worst = 0.0
        for t in ts:
            if a <= t <= b: worst = max(worst, t - prev); prev = t
        return max(worst, b - prev)
    def since(s, a): return sum(1 for _, t in s.acked if t > a)

def ready(addr, secs=600):
    """the server answers; returns its version"""
    end, last = time.time() + secs, ''
    while time.time() < end:
        try:
            if MYSQL:
                c = mysql(addr, db=None, timeout=60)
                with c.cursor() as q: q.execute('SELECT VERSION()'); v = q.fetchone()[0]
                c.close(); return v
            c = Redis(addr, timeout=60); assert c.call('PING') == b'PONG'
            v = c.call('INFO', 'server').split(b'redis_version:')[1].split()[0].decode(); c.close(); return 'redis ' + v
        except Exception as e: last = str(e); time.sleep(0.3)
    raise Fail('the database does not answer after %d s: %s' % (secs, last[:200]))
def schema(addr):
    c = mysql(addr, db=None)
    with c.cursor() as q:
        for x in ('CREATE DATABASE b', 'USE b', 'CREATE TABLE ledger (id BIGINT PRIMARY KEY, src INT, dst INT, pad VARCHAR(200)) ENGINE=InnoDB', 'CREATE TABLE acc (id INT PRIMARY KEY, bal BIGINT) ENGINE=InnoDB'): q.execute(x)
        q.executemany('INSERT INTO acc VALUES (%s, 1000)', [(i,) for i in range(1, 1001)])
    c.commit(); c.close()
def verify(addr, acked):
    """(lost ids, other faults as text)"""
    if MYSQL:
        c = mysql(addr, timeout=600)
        have, bal, other = set(), {i: 1000 for i in range(1, 1001)}, []
        with c.cursor() as q:
            q.execute('SELECT id, src, dst FROM ledger')
            for n, a, b in q.fetchall(): have.add(n); bal[a] -= 1; bal[b] += 1
            q.execute('SELECT id, bal FROM acc')
            wrong = sum(1 for i, v in q.fetchall() if bal[i] != v)
            if wrong: other.append('%d accounts disagree with the ledger' % wrong)
            q.execute('CHECK TABLE ledger, acc')
            r = [x for x in q.fetchall() if x[2] not in ('note',) and x[3] != 'OK']
            if r: other.append('CHECK TABLE: %s' % str(r)[:300])
        c.close()
        return [n for n in acked if n not in have], other
    c = Redis(addr, timeout=120)
    ids, lost, wrong = sorted(acked), [], 0
    for at in range(0, len(ids), 500):
        part = ids[at:at + 500]
        for n, v in zip(part, c.call('MGET', *['k:%d' % n for n in part])):
            if v is None: lost.append(n)
            elif v != value(n): wrong += 1
    c.close()
    return lost, ['%d values differ' % wrong] if wrong else []

# ---- one database on one disk
def dport(k, local=False): return (3306 if MYSQL else 6379) + k + (10 if local else 0)
def daddr(k, local=False): return (gip[VOLS[k][0]], dport(k, local))
def attach(k): return guest(k, 'attach', USER, SECRET, t=180)
def setup(k, local=False):
    a = {'proto': 'local', 'name': 'l%d' % k} if local else {}
    guest(k, 'mkfs', **a)
    guest(k, 'initdb', DB, str(dport(k, local)), PW, t=900, **a)
    v = ready(daddr(k, local))
    if MYSQL: schema(daddr(k, local))
    return v

def pct(x, p): x = sorted(x); return x[min(len(x) - 1, int(p * len(x)))] if x else 0
def scene_a(k):
    for local in ([False, True] if LOCAL else [False]):
        where = 'local-disk' if local else 'volume'
        a = {'proto': 'local', 'name': 'l%d' % k} if local else {}
        v = setup(k, local)
        l = Load(daddr(k, local), 8, keys=0 if MYSQL else 200000)
        t0 = time.time(); time.sleep(SECS); t1 = time.time()
        lat, acked, errs = list(l.lat), list(l.acked), list(l.err)
        stuck = l.stop()
        mid = [t for _, t in acked if t0 + 5 <= t <= t1]
        h = json.loads(guest(k, 'health', DB, str(dport(k, local)), **a))
        bench = '' if MYSQL else ' redis-benchmark(50 clients): %s' % guest(k, 'bench', str(dport(k, local)), t=250, **a)
        bad = errs or stuck or h['mount'] != 'rw' or h['write'] or not h['alive']
        say('RESULT a %s %s %s %s: %.0f %s/s over %d s, latency ms p50 %.1f p99 %.1f max %.0f, longest gap %.1f s, errors %d, fs %s, %s%s%s' % (
            VOLS[k][3], where, DB, v, len(mid) / (t1 - t0 - 5), 'commits' if MYSQL else 'SETs', SECS, 1000 * pct(lat, .5), 1000 * pct(lat, .99), 1000 * max(lat or [0]), l.gap(t0 + 5, t1),
            len(errs), h['mount'], 'database alive' if h['alive'] else 'DATABASE GONE', bench, ' PROBLEM %s %s' % (errs[:1], h) if bad else ''))
        if bad: problems.append('a %s %s' % (VOLS[k][3], where))
        guest(k, 'kill', DB, str(dport(k, local)), **a); guest(k, 'umount', **a)

def fault_scene(s):
    versions = par(lambda k: setup(k))
    keys = [k for k in VOLS if versions.get(k)]
    if not keys: raise Fail('no database starts')
    say('%s: databases up: %s' % (s, {VOLS[k][3]: versions[k] for k in keys}))
    loads = {k: Load(daddr(k), 4 if MYSQL else 8, rate=200 if MYSQL else 800) for k in keys}
    time.sleep(20)
    for k in keys:
        say('%s %s: %d acknowledged in the first 20 s, primary r%d' % (s, VOLS[k][3], len(loads[k].acked), cur[k][1]))
    old = {k: cur[k] for k in keys}
    other = {k: old[k][1] % 3 + 1 for k in keys}
    t0 = time.time(); note = {k: '' for k in keys}
    if s == 'b':
        for k in keys: stop('v%ds%d' % (k, old[k][1]))
    elif s == 'c':
        for k in keys: link(k, old[k][1], False); stop('v%ds%d' % (k, old[k][1]))
    elif s == 'd':
        for k in keys: stop('v%ds%d' % (k, other[k]))
    elif s == 'f':
        for k in keys: link(k, old[k][1], False)
    elif s == 'g':
        for k in keys:
            for i in (1, 2, 3):
                if i != old[k][1]: stop('v%ds%d' % (k, i))
    elif s == 'e':
        for n in GUESTS: vm('cut', n)
    say('%s: fault injected' % s)
    ends = {}
    if s in ('b', 'c', 'f'):
        def new_primary(k):
            if not wait(lambda: cur[k][0] > old[k][0], 120): note[k] += ' NO NEW PRIMARY in 120 s'; return
            at = [c for c in changes if c[1] == k and c[2] > old[k][0]][0][0]
            note[k] += ' new primary after %.1f s' % (at - t0)
        par(new_primary, keys)
        if s == 'f':
            time.sleep(max(0, t0 + 60 - time.time()))
            for k in keys: link(k, old[k][1], True)
            say('f: the network of the old primaries is back')
        mark = time.time()
        def resumed(k):
            if not wait(lambda: loads[k].since(max([c[0] for c in changes if c[1] == k] or [t0]) + 0.5), 240, 1): note[k] += ' WRITES DO NOT RESUME'
        par(resumed, keys)
        if s == 'f':
            def healed(k):
                if wait(lambda: whole(k), 600, 1): note[k] += ' all three healthy %.1f s after the network came back' % (time.time() - mark)
                else: note[k] += ' NOT HEALTHY 600 s after the network came back'
            par(healed, keys)
        time.sleep(30)
    elif s == 'd':
        time.sleep(60)
        for k in keys: replica(k, other[k])
        back = time.time(); say('d: the replicas are started again')
        def healed(k):
            time.sleep(3)
            if wait(lambda: whole(k), 600, 1): note[k] += ' all three healthy %.1f s after the return' % (time.time() - back)
            else: note[k] += ' NOT HEALTHY 600 s after the return'
        par(healed, keys)
        time.sleep(30)
    elif s == 'g':
        time.sleep(60)
        for k in keys:
            for i in (1, 2, 3):
                if i != old[k][1]: replica(k, i)
        back = time.time(); say('g: the replicas are started again')
        def resumed(k):
            n0 = len([1 for _, t in loads[k].acked if t > t0 + 5])
            if n0: note[k] += ' %d WRITES ACKNOWLEDGED WITHOUT A QUORUM' % n0
            if not wait(lambda: any(x['State'] == 'healthy' for x in (get(k, old[k][1], '/status/peers') or {}).get('Peers') or []), 300, 0.05): note[k] += ' NO HEALTHY REPLICA in 300 s'; return
            h = time.time()
            if not wait(lambda: loads[k].since(back), 120, 0.05): note[k] += ' WRITES DO NOT RESUME'; return
            first = min(t for _, t in loads[k].acked if t > back)
            note[k] += ' a quorum %.2f s after the return, the first write %.2f s after that' % (h - back, first - h)
            if cur[k][0] != old[k][0]: note[k] += ' (another primary meanwhile)'
            if wait(lambda: whole(k), 600, 1): note[k] += ', all three healthy %.1f s after the return' % (time.time() - back)
            else: note[k] += ' NOT HEALTHY 600 s after the return'
        par(resumed, keys)
        time.sleep(20)
    elif s == 'e':
        for k in keys:
            ends[k] = (list(loads[k].acked), list(loads[k].err), loads[k])
            loads[k].stop(hard=True)
        time.sleep(10)
        for n in GUESTS:
            rc, text = vm('boot', n, t=200)
            if rc: raise Fail('guest %s does not start again: %s' % (n, text[-600:]))
        say('e: the guests are up again')
        def again(k):
            attach(k); guest(k, 'mount', t=600); guest(k, 'start', DB, str(dport(k)))
            ready(daddr(k))
            note[k] += ' database answers %.1f s after the power cut (power off for 10 s of it)' % (time.time() - t0)
        ok = par(lambda k: again(k) or True, keys)
        keys = [k for k in keys if ok.get(k)]
        for k in set(ends) - set(keys):
            say('RESULT e %s %s: THE DATABASE DOES NOT COME BACK' % (VOLS[k][3], DB)); problems.append('e %s' % VOLS[k][3])
        loads = {k: Load(daddr(k), 4 if MYSQL else 8, rate=200 if MYSQL else 800, first=10**11) for k in keys}   # new numbers: nothing lost gets written again
        for k in keys:
            loads[k].acked[:0] = ends[k][0]
        time.sleep(30)
    def finish(k):
        l, name = loads[k], VOLS[k][3]
        t1 = time.time()
        gap = l.gap(t0 - 1, t1)
        after = l.since(t1 - 10)
        stuck = l.stop()
        acked = {n for n, _ in l.acked}
        h = json.loads(guest(k, 'health', DB, str(dport(k))))
        errs = (ends[k][1] if s == 'e' else []) + l.err
        res = 'acked %d' % len(l.acked)
        bad = []
        if stuck: bad.append('%d clients still wait for an answer' % stuck)
        if not after: bad.append('nothing acknowledged in the last 10 s')
        if h['mount'] != 'rw' or h['write']: bad.append('FILESYSTEM mount=%s write rc=%d' % (h['mount'], h['write']))
        if not h['alive']: bad.append('DATABASE PROCESS GONE')
        lost1 = other1 = None
        try:
            ready(daddr(k), 120)
            lost1, other1 = verify(daddr(k), acked)
        except Exception as e: bad.append('check failed: %s' % str(e)[:200])
        if lost1 is not None:
            res += ', lost %d of %d' % (len(lost1), len(acked))
            if lost1:
                at = dict(l.acked)
                res += ' (acknowledged %.2f to %.2f s before the fault)' % (t0 - max(at[n] for n in lost1), t0 - min(at[n] for n in lost1))
                if not (DB == 'redis-everysec' and s == 'e' and all(-1 < t0 - at[n] < 3 for n in lost1)): bad.append('LOST %d' % len(lost1))
            if other1: bad.append('; '.join(other1))
        # the database is killed, the filesystem unmounted and checked, and everything is read from the disk again
        try:
            guest(k, 'kill', DB, str(dport(k)))
            rep = guest(k, 'recheck', t=900).split()[-1]
            guest(k, 'start', DB, str(dport(k))); ready(daddr(k))
            lost2, other2 = verify(daddr(k), acked)
            res += '; after kill -9, unmount, xfs_repair -n (rc=%s) and restart: lost %d%s' % (rep, len(lost2), ', CHECK TABLE ok' if MYSQL and not other2 else '')
            if rep != '0': bad.append('xfs_repair -n rc=%s' % rep)
            if len(lost2) > len(lost1 or []) or other2: bad.append('after restart: lost %d %s' % (len(lost2), other2))
        except Exception as e: bad.append('restart failed: %s' % str(e)[:300])
        stall = 'longest without an acknowledgement %.1f s' % gap
        if 'NOT HEALTHY' in note[k]:
            with open('%s/%s-%s.status' % (OUT, s, name), 'w') as z:
                for i in (1, 2, 3):
                    for path in ('/status', '/status/peers', '/status/recovery'): z.write('r%d %s %s\n' % (i, path, json.dumps(get(k, i, path))))
            for i in (1, 2, 3):
                if 'recording supersede' in open('%s/v%ds%d.log' % (D, k, i), errors='replace').read(): note[k] += ' (r%d was left out of its own assignment and recorded a supersede: #15080)' % i
        e1 = ', client errors %d%s' % (len(errs), ' (first: %s)' % errs[0][1] if errs else '')
        say('RESULT %s %s %s: %s, %s, fs %s%s;%s; %s%s' % (s, name, DB, res, stall, h['mount'] if not h['write'] else h['mount'] + ' BUT WRITE FAILS', e1, note[k], versions[k],
            ' PROBLEM: ' + ' | '.join(bad) if bad or 'NO ' in note[k] or 'NOT ' in note[k] else ''))
        if bad or 'NO ' in note[k] or 'NOT ' in note[k]:
            problems.append('%s %s' % (s, name))
            say('%s %s guest kernel: %s' % (s, name, ' '.join(h['dmesg'].split())))
            open('%s/%s-%s.stuck' % (OUT, s, name), 'w').write(guest(k, 'stuck', t=60))
        open('%s/%s-%s.db.log' % (OUT, s, name), 'w').write(guest(k, 'log', t=60))
        open('%s/%s-%s.errors' % (OUT, s, name), 'w').write(''.join('%.1f %s\n' % (t - t0, e) for t, e in errs[:300]))
        return True
    done = par(finish, keys)
    for k in keys:
        if not done.get(k): problems.append('%s %s: the check did not finish' % (s, VOLS[k][3]))

gip = {}
def scene(s):
    global D
    D = '%s/%s' % (TOP, s)
    shutil.rmtree(TOP, ignore_errors=True); os.makedirs(D)
    for n in GUESTS:   # a guest that starts fresh: no session and no mount of the scene before
        vm('cut', n, t=60)
        rc, text = vm('boot', n, t=200)
        if rc: raise Fail('guest %s: %s' % (n, text[-600:]))
    cluster()
    cur.clear(); changes.clear(); watching[0] = True
    ws = [threading.Thread(target=watch, args=(k,), daemon=True) for k in VOLS]
    for t in ws: t.start()
    try:
        if not wait(lambda: all(whole(k) for k in VOLS), 180, 0.5): raise Fail('not all volumes become whole: %s' % {k: role(k) for k in VOLS})
        got = par(attach)
        if not all(got.values()): raise Fail('attach failed')
        if s == 'a':
            for k in VOLS:
                try: scene_a(k)
                except Exception as e:
                    traceback.print_exc(); say('RESULT a %s %s: FAILED %s' % (VOLS[k][3], DB, str(e)[:500])); problems.append('a %s' % VOLS[k][3])
        else: fault_scene(s)
    finally:
        watching[0] = False
        for t in ws: t.join(5)
        bad = any(p.startswith(s + ' ') for p in problems)
        for c in changes: say('%s: v%d epoch %d at r%d, %.1f s of the run' % (s, c[1], c[2], c[3], c[0] - t00)) if c[2] > 1 else None
        for n in [n for n in list(pr) if not n.startswith('fwd')]: stop(n)
        for k in list(to): sh('iptables -w -t nat -D PREROUTING -i swb0 -p tcp -d %s --dport %d -j DNAT --to-destination %s:%d' % (H, VOLS[k][2], ip(k, to.pop(k)), 3260 if VOLS[k][1] == 'iscsi' else 4420))
        for k in VOLS:
            for i in (1, 2, 3): link(k, i, True)
        for f in sorted(os.listdir(D)):
            if f.endswith('.log'):
                lines = open(D + '/' + f, errors='replace').readlines()
                full = [l.split()[1][:12] + ' ' + l.split('complete, ')[1].split(' (')[0] for l in lines if 'rebuild complete' in l]
                starts = sum('executor: rebuild start' in l for l in lines); below = [l.split('rejected ')[1].strip() for l in lines if 'live cursor seed rejected' in l]
                refused = [l.split()[1][:12] for l in lines if ('nvme: ' in l or 'iscsi' in l) and ' failed ' in l and 'temporarily unavailable' in l]
                if f[0] == 'v' and (starts or full or below or refused): say('LOG %s %s: rebuilds started %d, done %s; seeds below the frontier %s; refusals to the guest %d %s' % (s, f, starts, full, below, len(refused), (refused[0], refused[-1]) if refused else ''))
                with gzip.open('%s/%s-%s.gz' % (OUT, s, f), 'wt') as z: z.write(''.join(lines[-60000:]))
        for n in GUESTS:
            open('%s/%s-%s.dmesg' % (OUT, s, KOF[n]), 'w').write(vm('ssh', n, 'dmesg | tail -n 300', t=30)[1])

def main():
    global OUT, B
    os.makedirs(OUT, exist_ok=True)
    say('db=%s targets=%s scenes=%s bin=%s write-through=%d' % (DB, [v[3] for v in VOLS.values()], ''.join(SCENES), BIN, WT))
    rc, text = vm('image', *[KOF[n] for n in GUESTS], t=900)
    say(text[-600:].replace('\n', '; '))
    if rc: return 1
    for n in GUESTS:
        rc, text = vm('up', n, KOF[n], MEM[n], '2')
        say(text[-1500:])
        if rc: return 1
        gip[n] = vm('ip', n)[1]
    open('/tmp/g.py', 'w').write(GUEST)
    for n in GUESTS:
        rc, text = vm('put', n, '/tmp/g.py', '/root')
        if rc: say('put', text[-300:]); return 1
        say(KOF[n], vm('ssh', n, 'uname -r; (/usr/libexec/mysqld --version; redis-server --version) 2>/dev/null; sync')[1].replace('\n', ' | '))
    network()
    say(run(['df', '-h', '/tmp', '.'])[1].replace('\n', ' | '))
    top = OUT
    for n, s in enumerate(SCENES):
        if len(SCENES) > len(set(SCENES)): OUT = '%s/%d' % (top, n + 1); os.makedirs(OUT, exist_ok=True)   # the same scene again: files of its own
        B = os.path.abspath('bin-' + BIN.split(',')[n % len(BIN.split(','))])
        say('==== scene %s %s' % (s, B.split('/')[-1]))
        try: scene(s)
        except Exception as e:
            traceback.print_exc(); say('RESULT %s: THE SCENE FAILED: %s' % (s, str(e)[:700])); problems.append('%s scene' % s)
    return 1 if problems else 0

rc = 1
try: rc = main()
finally:
    for n, p in list(pr.items()): p.kill()
    for n in GUESTS: vm('down', n, t=30)
    os.system('chmod -R a+rX %s' % OUT)
    say('problems: %s' % (problems or 'none'))
    say('total %.0f s, rc=%d' % (time.time() - t00, rc))
sys.exit(rc)
PY
