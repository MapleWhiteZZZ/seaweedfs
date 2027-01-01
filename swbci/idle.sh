#!/bin/bash
# idle.sh <rounds>: CPU of one tick and of one status snapshot of a blockmaster
# with idle healthy volumes, the code before and after the change in turns on
# one machine. Counts the calls of volumesServedBy through a patched copy.
set -o pipefail
for d in swbbase seaweed-block; do
  p=$d/core/host/master
  cp swbci/idle_test.go.txt $p/zz_idle_test.go
  python3 -I - $p <<'P' || exit 2
import sys
p = sys.argv[1]
f = p + '/journal_isolation.go'
s = open(f).read()
old = 'func (h *Host) volumesServedBy(server string) []string {\n'
assert s.count(old) == 1
open(f, 'w').write(s.replace(old, old + '\tdefer zzCount(time.Now())\n'))
if '"time"' not in s:
    s = open(f).read().replace('import (\n', 'import (\n\t"time"\n', 1)
    open(f, 'w').write(s)
open(p + '/zz_count.go', 'w').write('''package master

import (
	"sync/atomic"
	"time"
)

var zzLists, zzListNanos atomic.Int64

func zzCount(start time.Time) { zzLists.Add(1); zzListNanos.Add(int64(time.Since(start))) }
''')
P
  (cd $d && go test -c -o /tmp/idle-$d.test ./core/host/master) || exit 2
done
nproc
rc=0
for i in $(seq $1); do for d in swbbase seaweed-block; do
  echo "== round $i $d"
  (cd $d/core/host/master && timeout 900 /tmp/idle-$d.test -test.v -test.timeout 15m -test.run '^TestZZIdleTick$' 2>/dev/null | grep -E 'volumes:|^--- FAIL|^panic' | sed 's/^ *zz_idle_test.go:[0-9]*: //') || rc=1
done; done
exit $rc
