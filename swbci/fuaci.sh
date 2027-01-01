#!/bin/bash
# fuaci.sh <rounds> <seconds>: writes per second and latency with 1, 8 and 32 FUA writes in flight, three replicas; before (bin-base) and after (bin-head) in turn, on a throwaway machine.
T=$HOME/.cache/gotmp/swblock; mkdir -p $T/tools $T/runs/ret; cp swbci/ret1.py swbci/nvt.py $T/tools/; nproc; df -h $HOME | tail -1
for n in $(seq $1); do for b in bin-base bin-head; do timeout 300 python3 swbci/fuasync.py $b $2 2>&1 | sed "s/^/round $n /"; done; done | tee $OUT/all.txt
python3 - $OUT/all.txt <<'P'
import re, statistics, sys
d = {}
for m in re.finditer(r'(bin-\w+) fua qd=(\d+): (\d+) writes/s, median ([\d.]+) ms, p99 ([\d.]+) ms, errors (\d+); log syncs per write: primary ([\d.]+), replicas ([\d.]+) and ([\d.]+)', open(sys.argv[1]).read()):
    d.setdefault((int(m[2]), m[1]), []).append(tuple(map(float, m.groups()[2:])))
for k in sorted(d):
    v = d[k]; print('qd %-3d %s: writes/s %s (median %.0f); median latency %s ms; p99 %s ms (median %.1f); errors %d; log syncs per write of a replica %.2f' % (k[0], k[1], '/'.join('%.0f' % x[0] for x in v), statistics.median(x[0] for x in v),
        '/'.join('%.1f' % x[1] for x in v), '/'.join('%.1f' % x[2] for x in v), statistics.median(x[2] for x in v), sum(x[3] for x in v), statistics.mean(x[5] for x in v)))
P
