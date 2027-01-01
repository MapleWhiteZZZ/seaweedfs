"""csilib.py: blockmaster, blockcsi and the volume processes the master asks for, on this machine, without Kubernetes.
The harness does what kubelet, external-provisioner and the launcher's apply step do. Needs sudo (mount, iscsiadm, nvme)."""
import vmonly  # refuses to run outside a VM
import glob, json, os, re, shutil, signal, socket, subprocess, time
os.environ.pop('INVOCATION_ID', None)
R = os.environ.get('SWB') or os.path.expanduser('~/.cache/gotmp/swblock')
S = [] if os.geteuid() == 0 else ['sudo', '-n']
def sh(*a, ok=True, **k):
    r = subprocess.run(a, capture_output=True, text=True, **k)
    if ok and r.returncode: raise RuntimeError('%s: rc=%d %s' % (' '.join(a), r.returncode, (r.stdout + r.stderr).strip()[-800:]))
    return r.stdout.strip() if ok else r
class Csi:
    stage_secs = 0
    def __init__(s, binv, csi, rf=1, proto='iscsi', ack='sync-quorum', extra_master=(), extra_volume=()):
        s.bin, s.csi, s.rf, s.proto, s.ack, s.xm, s.xv = os.path.abspath(binv), os.path.abspath(csi), rf, proto, ack, list(extra_master), list(extra_volume)
        s.d = '%s/runs/csi/%d' % (R, os.getpid()); os.makedirs(s.d, exist_ok=True)
        def free(b):
            for p in range(b, b + 40):
                with socket.socket() as k:
                    try: k.bind(('127.0.0.1', p))
                    except OSError: return False
            return True
        s.base = next(b for b in [21000 + ((os.getpid() + i) % 250) * 40 for i in range(250)] if free(b))
        s.m = '127.0.0.1:%d' % s.base; s.sock = s.d + '/csi.sock'; s.pr = {}; s.args = {}
        n = max(rf, 1)
        open(s.d + '/spec.yaml', 'w').write('nodes:\n' + ''.join('  - {server_id: s%d, data_addr: "127.0.0.%d:%d", ctrl_addr: "127.0.0.%d:%d", pools: [{pool_id: default, total_bytes: 1099511627776, free_bytes: 1099511627776, block_size: 4096}]}\n' % (i, i, s.base + 5 * i, i, s.base + 5 * i + 1) for i in range(1, n + 1)))
        try: s.master(); s.plugin()
        except BaseException: s.close(); raise
    def spawn(s, name, args, sudo=False):
        s.pr[name] = subprocess.Popen((S if sudo else []) + args, stdout=open('%s/%s.log' % (s.d, name), 'ab'), stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, cwd=s.d)
    def kill(s, name, sig=signal.SIGKILL):
        p = s.pr.pop(name)
        if p.args[0] == 'sudo':
            for c in subprocess.run(['pgrep', '-P', str(p.pid)], capture_output=True, text=True).stdout.split():
                if s.d in open('/proc/%s/cmdline' % c).read().replace('\0', ' '): sh(*S, 'kill', '-%d' % sig, c, ok=False)
        else: p.send_signal(sig)
        p.wait()
    def master(s):
        s.spawn('m', [s.bin + '/blockmaster', '--authority-store', s.d + '/m', '--lifecycle-store', s.d + '/l', '--listen', s.m, '--cluster-spec', s.d + '/spec.yaml', '--expected-slots-per-volume', str(s.rf),
                '--lifecycle-product-loop-interval', '200ms', '--launcher-loop-interval', '200ms', '--launcher-manifest-dir', s.d + '/manifests', '--launcher-replication-ack', s.ack, '--freshness-window', '5s',
                '--launcher-iscsi-port-base', str(s.base + 25), '--launcher-nvme-port-base', str(s.base + 30), '--launcher-status'] + s.xm)
        s.wait(lambda: s.port(s.m), 20, 'blockmaster listens')
    def plugin(s):
        s.spawn('csi', ['env', 'PATH=' + os.environ.get('CSI_PATH', '') + ':/usr/sbin:/usr/bin:/sbin:/bin', s.csi, '--endpoint', 'unix://' + s.sock, '--master', s.m, '--node-id', 's1', '--state-dir', s.d + '/csistate'], sudo=True)
        s.wait(lambda: os.path.exists(s.sock) and sh(*S, 'chmod', '666', s.sock) == '', 20, 'blockcsi listens')
    @staticmethod
    def port(a):
        h, p = a.rsplit(':', 1)
        try: socket.create_connection((h, int(p)), 1).close(); return True
        except OSError: return False
    @staticmethod
    def wait(f, secs, what):
        end = time.time() + secs
        while time.time() < end:
            v = f()
            if v: return v
            time.sleep(0.1)
        raise RuntimeError('not in %d s: %s' % (secs, what))
    def call(s, method, **req):
        r = subprocess.run([R + '/bin/csidrive', s.sock, method, json.dumps(req)], capture_output=True, text=True)
        if r.returncode: raise RuntimeError('%s: %s' % (method, r.stderr.strip()))
        return json.loads(r.stdout)
    def cap(s, fs, flags=()):
        return {'mount': {'fsType': fs, 'mountFlags': list(flags)}, 'accessMode': {'mode': 'SINGLE_NODE_WRITER'}}
    def volumes(s, vid):
        """starts the processes the master's rendered manifests ask for"""
        def ready():
            fs = glob.glob(s.d + '/manifests/*.yaml'); return fs if len(fs) >= s.rf else None
        for f in s.wait(ready, 40, 'manifests of ' + vid):
            a = [x for x in re.findall(r'^\s+- ["\']?(--.*?)["\']?$', open(f).read().split('\n            containers:\n')[-1], re.M) if not x.startswith('--durable-root=')]
            sid = next(x.split('=', 1)[1] for x in a if x.startswith('--server-id='))
            # every server has its own loopback address, as a node has its own IP
            a = [x if x.startswith('--master=') else x.replace('127.0.0.1:', '127.0.0.%s:' % sid[1:]) for x in a]
            st = '%s/%s' % (os.environ['STORES'], os.path.basename(s.d)) if os.environ.get('STORES') else s.d
            for x in ('%s/%s/store' % (st, sid), '%s/%s/locks' % (s.d, sid)): os.makedirs(x, exist_ok=True); os.chmod(x, 0o700)
            s.args[sid] = [s.bin + '/blockvolume', '--volume-lock-dir-test-only', '%s/%s/locks' % (s.d, sid), '--durable-root', '%s/%s/store' % (st, sid), '--heartbeat-interval', '200ms'] + a + s.xv
            if sid not in s.pr: s.spawn(sid, s.args[sid])
    def create(s, name, size, fs, params=None, limit=0):
        r = {'requiredBytes': str(size)}
        if limit: r['limitBytes'] = str(limit)
        v = s.call('Controller/CreateVolume', name=name, capacityRange=r, volumeCapabilities=[s.cap(fs)], parameters=dict({'replicationFactor': str(s.rf), 'protocol': s.proto}, **(params or {})))['volume']
        s.volumes(v['volumeId']); return v
    def attach(s, v, fs, flags=()):
        end = time.time() + 60
        while True:
            try: pc = s.call('Controller/ControllerPublishVolume', volumeId=v['volumeId'], nodeId='s1', volumeCapability=s.cap(fs, flags), volumeContext=v.get('volumeContext', {})).get('publishContext', {}); break
            except RuntimeError as e:
                if time.time() > end: raise
                time.sleep(0.5)
        st, t = '%s/stage-%s' % (s.d, v['volumeId']), '%s/pod-%s' % (s.d, v['volumeId']); sh(*S, 'mkdir', '-p', st)
        s.stage_errors, end = [], time.time() + s.stage_secs # 0: one attempt; kubelet repeats a stage that failed
        while True:
            try: s.call('Node/NodeStageVolume', volumeId=v['volumeId'], stagingTargetPath=st, volumeCapability=s.cap(fs, flags), publishContext=pc, volumeContext=v.get('volumeContext', {})); break
            except RuntimeError as e:
                s.stage_errors.append(str(e)[-300:])
                if time.time() > end: raise
                time.sleep(1)
        s.call('Node/NodePublishVolume', volumeId=v['volumeId'], stagingTargetPath=st, targetPath=t, volumeCapability=s.cap(fs, flags), publishContext=pc, volumeContext=v.get('volumeContext', {}))
        sh(*S, 'chmod', '777', t); return st, t
    def detach(s, v, st, t):
        s.call('Node/NodeUnpublishVolume', volumeId=v['volumeId'], targetPath=t)
        s.call('Node/NodeUnstageVolume', volumeId=v['volumeId'], stagingTargetPath=st)
    def close(s):
        """leaves nothing mounted or logged in from this run"""
        for l in reversed(open('/proc/mounts').read().splitlines()):
            if l.split()[1].startswith(s.d + '/'): sh(*S, 'umount', '-l', l.split()[1], ok=False)
        r = sh(*S, 'iscsiadm', '-m', 'session', ok=False)
        for l in r.stdout.splitlines():
            f = l.split()
            if any(':%d,' % p in f[2] for p in range(s.base, s.base + 40)): sh(*S, 'iscsiadm', '-m', 'node', '-T', f[3], '-p', f[2].split(',')[0], '-u', ok=False); sh(*S, 'iscsiadm', '-m', 'node', '-T', f[3], '-p', f[2].split(',')[0], '-o', 'delete', ok=False)
        for c in glob.glob('/sys/class/nvme/nvme*'):
            try: a = open(c + '/address').read()
            except OSError: continue
            if any('trsvcid=%d' % p in a for p in range(s.base, s.base + 40)): sh(*S, 'nvme', 'disconnect', '-d', os.path.basename(c), ok=False)
        for n in list(s.pr): s.kill(n)
