#!/bin/bash
# expand.sh <rounds> [<versions, comma>] [<more arguments of expand.py>]: tools/expand.py with all its events on bin-head, or the versions in turns. Needs bins=1 add=tools/gha/expand.sh add=tools/expand.py add=tools/nvt.py add=tools/ret1.py
W=$HOME/.cache/gotmp/swblock; mkdir -p $W/tools $W/runs/ret; cp swbci/*.py $W/tools/; bad=0; nproc; free -m | sed -n 2p
v=${2:-head}; more=${3:-}
for i in $(seq ${1:-2}); do for b in ${v//,/ }; do
  echo "== $b, round set $i"; timeout 900 python3 -u $W/tools/expand.py $PWD/bin-$b seed=$i $more > $OUT/expand-$b-$i.txt 2>&1; rc=$?
  cut -c1-900 $OUT/expand-$b-$i.txt; echo "$b, round set $i: rc=$rc"
  if [ $rc != 0 ] || ! grep -q "^RESULT bin-$b: ok;" $OUT/expand-$b-$i.txt; then bad=1; mkdir -p $OUT/logs-$b-$i; cp $W/runs/ret/*/*.log $OUT/logs-$b-$i/ 2>/dev/null; fi
  rm -rf $W/runs/ret/*
done; done
exit $bad
