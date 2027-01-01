#!/bin/bash
# expand.sh <rounds>: tools/expand.py with all its events on bin-head. Needs bins=1 add=tools/gha/expand.sh add=tools/expand.py add=tools/nvt.py add=tools/ret1.py
W=$HOME/.cache/gotmp/swblock; mkdir -p $W/tools $W/runs/ret; cp swbci/*.py $W/tools/; bad=0; nproc; free -m | sed -n 2p
for i in $(seq ${1:-2}); do
  echo "== round set $i"; timeout 900 python3 -u $W/tools/expand.py $PWD/bin-head seed=$i > $OUT/expand-$i.txt 2>&1; rc=$?
  cut -c1-900 $OUT/expand-$i.txt; echo "round set $i: rc=$rc"
  if [ $rc != 0 ] || ! grep -q '^RESULT bin-head: ok;' $OUT/expand-$i.txt; then bad=1; mkdir -p $OUT/logs-$i; cp $W/runs/ret/*/*.log $OUT/logs-$i/ 2>/dev/null; fi
  rm -rf $W/runs/ret/*
done
exit $bad
