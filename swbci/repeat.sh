#!/bin/bash
# TestARebuildIsOfTheVolumesBlocks many times with -race. $1=close: a sender that
# gives up closes its end, as its caller does, so that the reason is printed.
# $1=fix: also no background checkpoint on the primary, which the test does not hold back.
set -u
cd seaweed-block
f=core/recovery/rebuild_sizes_test.go
python3 - "$f" "$1" <<'PY'
import sys
p, mode = sys.argv[1], sys.argv[2]
s = open(p).read()
old = '.Run(context.Background(), 7, 0, head)\n'
assert s.count(old) == 1
s = s.replace(old, old + '\t\t\tif sent != nil {\n\t\t\t\tpc.Close()\n\t\t\t}\n')
if mode == 'fix':
    old = '\t\t\tblocks := primary.VolumeBlocks()\n'
    assert s.count(old) == 1
    s = s.replace(old, '\t\t\tprimary.DisableAutoFlushForRecoveryTest()\n' + old)
open(p, 'w').write(s)
PY
go test -race -count=400 -timeout 30m -run '^TestARebuildIsOfTheVolumesBlocks$' ./core/recovery > ../out/rep.log 2>&1
rc=$?
grep -E 'rebuild_sizes_test.go:[0-9]+:|^ok|^FAIL|^panic' ../out/rep.log | sed 's/[0-9a-f]\{8,\}//' | cut -c1-300 | tail -n 12
echo "failed runs: $(grep -c -- '^    --- FAIL' ../out/rep.log)"
exit $rc
