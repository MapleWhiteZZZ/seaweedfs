#!/bin/bash
# one tick of an idle blockmaster with 10 to 300 volumes, and one lookup, before and after the change, in turns on one machine
top=$(git rev-parse --show-toplevel); sb=$top/seaweed-block; here=$PWD; P=$(readlink -f swbci/quiet.patch); cp swbci/zz_idle_test.go.txt $sb/core/host/master/zz_idle_test.go
cd $sb && go test -c -o $here/head.test ./core/host/master && (cd $top && git apply -R $P) && go test -c -o $here/base.test ./core/host/master || exit 1
cd core/host/master; for i in 1 2 3; do for v in base head; do echo "== $v $i"; $here/$v.test -test.v -test.run '^TestZZIdleTick$' -test.timeout 280s 2>&1 | grep -E 'volumes:|FAIL|panic'; done; done
