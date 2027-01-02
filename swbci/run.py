#!/usr/bin/env python3
"""One job of a test branch. JOB is its description (JSON); what is worth keeping goes to out/.

seaweed-block/ is the change, swbbase/ the code it starts from."""
import concurrent.futures as cf, json, os, re, runpy, shutil, subprocess, sys, tempfile, time

J = json.loads(os.environ['JOB'])
TOP = os.getcwd()
OUT = TOP + '/out'
HEAD, BASE = TOP + '/seaweed-block', TOP + '/swbbase'
os.makedirs(OUT, exist_ok=True)
os.environ.setdefault('GOFLAGS', '-buildvcs=false')
os.environ.pop('INVOCATION_ID', None)  # the runner is a systemd unit; blockvolume refuses its test-only flags in one
summary = open(OUT + '/summary.txt', 'w')


def say(*a):
    line = ' '.join(str(x) for x in a)
    print(line, flush=True)
    print(line, file=summary, flush=True)


def run(cmd, cwd, log, timeout=None, env=None):
    with open(log, 'wb') as f:
        try:
            return subprocess.run(cmd, cwd=cwd, stdout=f, stderr=subprocess.STDOUT, timeout=timeout, env=env).returncode
        except subprocess.TimeoutExpired:
            f.write(b'\nkilled: out of time\n')
            return 124


KEEP = re.compile(r'^\s*--- FAIL|^panic: |^fatal error|WARNING: DATA RACE|^FAIL|_test\.go:\d+: |\.go:\d+:\d+: ')


def failures(log, most=60):
    """The failed tests of a verbose log with the lines they wrote."""
    lines = open(log, errors='replace').read().splitlines()
    out, last = [], []
    for l in lines:
        if re.match(r'^\s*=== (RUN|NAME|CONT)', l):
            last = last[-40:] if l.strip().startswith('=== NAME') else []
        elif re.search(r'_test\.go:\d+: ', l):
            last.append(l)
        if re.match(r'^\s*--- FAIL', l):
            out += last[-12:] + [l]
            last = []
        elif re.match(r'^(panic: |fatal error|WARNING: DATA RACE|FAIL\s|# )', l) or re.search(r'\.go:\d+:\d+: ', l):
            out.append(l)
    return [x[:900] for x in out[:most]]


def tests():
    d = BASE if J.get('tree') == 'base' else HEAD
    b = tempfile.mkdtemp() + '/t.test'
    cmd = ['go', 'test', '-c', '-o', b]
    if J.get('race'):
        cmd.append('-race')
    if J.get('tags'):
        cmd += ['-tags', J['tags'].replace('+', ' ')]
    t0 = time.time()
    if run(cmd + [J['pkg']], d, OUT + '/build.log'):
        say('build failed')
        say(open(OUT + '/build.log').read()[-3000:])
        return 1
    pd = os.path.join(d, J['pkg'])
    listed = subprocess.run([b, '-test.list', J.get('run') or '.*'], cwd=pd, capture_output=True, text=True).stdout
    names = [t for t in listed.split() if re.match(r'^(Test|Example|Fuzz)', t)]
    if J.get('skip'):
        names = [t for t in names if not re.search(J['skip'], t)]
    i, n = (int(x) for x in J.get('shard', '1/1').split('/'))
    names = names[i - 1::n]
    if not names:
        say('no test matches')
        return 1
    procs = int(J.get('procs', 2))
    say('built in %.0f s; %d tests in %d processes' % (time.time() - t0, len(names), procs))
    count = str(J.get('count', 1))

    def part(k):
        mine = names[k::procs]
        if not mine:
            return 0, ''
        log = '%s/part%d.log' % (OUT, k)
        t = time.time()
        rc = run([b, '-test.count=' + count, '-test.v', '-test.timeout=' + J.get('timeout', '40m'), '-test.run', '^(' + '|'.join(mine) + ')$'], pd, log)
        text = open(log, errors='replace').read()
        done = {v: len(re.findall(r'^--- %s: ' % v, text, re.M)) for v in ('PASS', 'FAIL', 'SKIP')}
        s = 'part %d: rc=%d, %d tests, %s, %.0f s' % (k, rc, len(mine), done, time.time() - t)
        if rc:
            s += '\n' + '\n'.join(failures(log))
        slow = sorted(((float(s), t) for t, s in re.findall(r'^--- (?:PASS|FAIL): (\S+) \(([\d.]+)s\)', text, re.M)), reverse=True)[:3]
        s += '\n   slowest: ' + ', '.join('%s %.0fs' % (t, x) for x, t in slow)
        return rc, s

    bad = 0
    with cf.ThreadPoolExecutor(procs) as ex:
        for rc, s in ex.map(part, range(procs)):
            if s:
                say(s)
            bad |= rc
    return 1 if bad else 0


def gocmd():
    d = BASE if J.get('tree') == 'base' else HEAD
    rc = run(['go'] + J['args'].split(), d, OUT + '/go.log')
    text = open(OUT + '/go.log', errors='replace').read()
    say('\n'.join(l for l in text.splitlines() if re.match(r'^(ok|FAIL|---|panic)', l))[-6000:])
    if rc:
        say('\n'.join(failures(OUT + '/go.log')))
    return rc


def check():
    bad = 0
    changed = subprocess.run('diff -rq swbbase seaweed-block | grep -o "seaweed-block[^ :]*[ :]*[^ ]*\\.go" | sed "s/: /\\//" | sort -u', shell=True, cwd=TOP, capture_output=True, text=True).stdout.split()
    fmt = []
    for f in changed:
        if not os.path.exists(TOP + '/' + f):
            continue
        if subprocess.run(['gofmt', '-l', f], cwd=TOP, capture_output=True, text=True).stdout.strip():
            old = f.replace('seaweed-block', 'swbbase', 1)
            before = os.path.exists(TOP + '/' + old) and subprocess.run(['gofmt', '-l', old], cwd=TOP, capture_output=True, text=True).stdout.strip()
            if not before:
                fmt.append(f)
    say('changed go files: %d; gofmt: %s' % (len(changed), fmt or 'ok'))
    bad |= bool(fmt)
    for name, cmd in (('build', 'go build ./...'), ('vet', 'go vet ./...'), ('vet v3', 'go vet -tags swblock_format_v3_test ./core/...'),
                      ('internal', 'go test -count=1 ./internal/...'), ('schema', 'go test -count=1 -run TestStatusSchemaDoc ./core/host/volume')):
        log = OUT + '/' + name.replace(' ', '-') + '.log'
        t = time.time()
        rc = run(cmd.split(), HEAD, log)
        say('%s: rc=%d (%.0f s)' % (name, rc, time.time() - t))
        if rc:
            say('\n'.join(failures(log)) or open(log, errors='replace').read()[-3000:])
        bad |= rc
    return 1 if bad else 0


def red():
    files = J['files'].split(',')
    o = OUT + '/overlay.json'
    json.dump({'Replace': {'%s/%s' % (BASE, f): '%s/%s' % (HEAD, f) for f in files}}, open(o, 'w'))
    rc = run(['go', 'test', '-overlay', o, J['pkg'], '-count=1', '-v', '-timeout', '5m', '-run', J['run']], BASE, OUT + '/red.log')
    say('\n'.join(failures(OUT + '/red.log')))
    say('on the code before the change: rc=%d (it must not be 0)' % rc)
    return 0 if rc else 1


def mut():
    M = runpy.run_path(TOP + '/swbci/' + os.path.basename(J['file']))['M']
    warm = run(['go', 'test', '-count=1', '-run', 'XXX', J['pkg']], HEAD, OUT + '/warm.log')

    def one(m):
        name, file, old, new = m[:4]
        src = open('%s/%s' % (HEAD, file)).read()
        if src.count(old) != 1:
            return 1, 'ERROR  %s: the text occurs %d times' % (name, src.count(old))
        d = tempfile.mkdtemp()
        open(d + '/m.go', 'w').write(src.replace(old, new))
        json.dump({'Replace': {'%s/%s' % (HEAD, file): d + '/m.go'}}, open(d + '/o.json', 'w'))
        t = time.time()
        r = subprocess.run(['go', 'test', '-p', '2', '-overlay', d + '/o.json', J['pkg'], '-count=1', '-timeout', J.get('timeout', '4m'), '-run', J.get('run', '.')], cwd=HEAD, capture_output=True, text=True, errors='replace')
        out = r.stdout + r.stderr
        failed = sorted(set(re.findall(r'--- FAIL: (\S+)', out)))
        shutil.rmtree(d, ignore_errors=True)
        if r.returncode == 0:
            v = 'MISSED'
        elif '[build failed]' in out or '[setup failed]' in out:
            v = 'ERROR  does not compile: ' + ' '.join(re.findall(r'\S+\.go:\d+:\d+: .*', out)[:2])
        elif not failed and 'panic: test timed out' in out:
            # Out of time proves nothing unless one test itself hung: the package may just be slow.
            m = re.search(r'running tests:\n((?:\s+\S+ \([^)]*\)\n?)+)', out)
            took = [(t, int(a or 0) * 60 + int(b or 0)) for t, a, b in re.findall(r'(\S+) \((?:(\d+)m)?(?:(\d+)s)?\)', m.group(1))] if m else []
            failed = ['HUNG %s(%ds)' % x for x in took if x[1] >= 100]
            v = 'caught' if failed else 'ERROR  out of time, no test failed or hung:'
        elif failed or 'panic:' in out:
            v = 'caught'
        else:
            v = 'ERROR  ' + out.strip()[-300:]
        return v != 'caught', '%-7s %s (%.0f s) %s' % (v, name, time.time() - t, ' '.join(failed)[:300])

    bad = 0
    with cf.ThreadPoolExecutor(int(J.get('procs', 3))) as ex:
        for b, s in ex.map(one, M):
            say(s)
            bad |= b
    return 1 if bad else 0


def script():
    if J.get('bins'):
        more = [(TOP + '/swbalso/' + n, 'bin-' + n) for n in (sorted(os.listdir(TOP + '/swbalso')) if os.path.isdir(TOP + '/swbalso') else [])]
        for d, o in [(HEAD, 'bin-head'), (BASE, 'bin-base')] + more:
            os.makedirs(TOP + '/' + o, exist_ok=True)
            for c in ('blockmaster', 'blockvolume', 'blockcsi', 'sw-block'):
                if run(['go', 'build', '-o', '%s/%s/%s' % (TOP, o, c), './cmd/' + c], d, OUT + '/build.log', env=dict(os.environ, CGO_ENABLED='0')):
                    say('build failed', o, c, open(OUT + '/build.log').read()[-2000:])
                    return 1
    p = subprocess.Popen(['bash', 'swbci/' + J['script']] + J.get('args', '').split(), cwd=TOP, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors='replace', env=dict(os.environ, OUT=OUT))
    for line in p.stdout:
        say(line.rstrip()[:1000])
    return p.wait()


rc = {'test': tests, 'go': gocmd, 'check': check, 'red': red, 'mut': mut, 'sh': script}[J['kind']]()
say('rc=%d' % rc)
sys.exit(1 if rc else 0)
