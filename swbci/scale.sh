#!/bin/bash
# What a scrape of blockmaster costs with 10, 100 and 300 volumes, with the code
# of swbalso/master, then with the kept server sets of the separate change on top.
cd swbalso/master || exit 2
cp ../../swbci/scale_test.go.txt core/host/master/zz_scale_test.go
run() { SCALE="10 100 300" timeout 900 go test ./core/host/master -count=1 -v -timeout 15m -run '^TestZZScale$' 2>&1 | grep -E 'SCALE|^--- FAIL|^FAIL|^ok|^panic|_test.go:|\.go:[0-9]+:[0-9]+' | grep -v '^20[0-9][0-9]/' | tail -20; return ${PIPESTATUS[0]}; }
rc=0
echo "== this change"; run || rc=1
patch -p1 < ../../swbci/served.patch || exit 2
echo "== with the kept server sets"; run || rc=1
exit $rc
