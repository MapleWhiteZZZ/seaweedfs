#!/bin/bash
# diag2.sh <rounds> <version> <arguments of reload.py>: after a round that did not end healthy, how each restarted process started and how its log ends.
W=$HOME/.cache/gotmp/swblock; mkdir -p $W/tools $W/runs/ret; cp swbci/*.py $W/tools/
n=$1 b=$2; shift 2
for i in $(seq $n); do
  echo "== $b, round $i: $*"; timeout 300 python3 -u $W/tools/reload.py $PWD/bin-$b "$@" > /tmp/r.txt 2>&1; grep -E '^bin-|success R=' /tmp/r.txt | cut -c1-400
  if grep -q 'NOT healthy' /tmp/r.txt; then
    for f in $W/runs/ret/*/s[23].log; do echo "-- $(basename $f)"
      grep -vE 'g7-debug|Write failed|Flush failed|fan-out failed' $f | awk '/WAL\/extent sync/{n++} n==2' | head -40 | cut -c1-300; echo "-- last"; tail -5 $f | cut -c1-300; done
  fi
  rm -rf $W/runs/ret/*
done
