#!/bin/bash
# longci.sh <first seed> <last seed>: the random histories of rebuild_held_test.go, with other seeds than the 12 in the repository.
cd seaweed-block || exit 1; f=core/transport/rebuild_held_test.go
sed -i "s/for seed := int64(1); seed <= 12; seed++ {/for seed := int64($1); seed <= $2; seed++ {/" $f; echo "changed loops: $(grep -c "seed <= $2;" $f)"
go test ./core/transport -count=1 -timeout 50m -run '^(TestARebuildOfAnyHistoryLeavesEqualBlocks|TestRebuildsThatBreakLeaveEqualBlocks)$' -v > $OUT/long.log 2>&1; rc=$?
grep -E '^ *--- FAIL|^panic|_test.go:[0-9]+: ' $OUT/long.log | grep -v 'rebuilds broke\|rebuilds sent' | head -60
echo "passed: $(grep -c -- '--- PASS' $OUT/long.log), failed: $(grep -c -- '--- FAIL' $OUT/long.log)"
python3 - $OUT/long.log <<'P'
import re, sys
t = open(sys.argv[1], errors='replace').read()
r = [tuple(map(int, x)) for x in re.findall(r'(\d+) rebuilds sent (\d+) of (\d+) blocks', t)]
if r: print('%d histories, %d rebuilds; they sent %.1f%% of the blocks, per history %.0f%% to %.0f%%' % (len(r), sum(x[0] for x in r), 100 * sum(x[1] for x in r) / sum(x[2] for x in r), min(100 * x[1] / x[2] for x in r), max(100 * x[1] / x[2] for x in r)))
P
exit $rc
