#!/bin/bash
# sg.sh <bin dir>:<space|rebuild>...: real processes on the runner, user space.
W=$HOME/.cache/gotmp/swblock; mkdir -p $W/tools $W/runs/ret $W/runs/agents/metrics/raw; cp swbci/*.py $W/tools/
nproc; free -m | sed -n 2p; df -T $W | tail -1
rc=0
for run in "$@"; do
  IFS=: read -r b c <<<"$run"; echo "== $b $c"
  timeout 400 python3 -u $W/tools/sg.py $PWD/$b $c > out.txt 2>&1; x=$?; cut -c1-200 out.txt | tail -n 90; echo "rc=$x"
  # the base has no metric of a rebuild: its run is only shown
  [ $x = 0 ] || [ "$b" = bin-base ] || rc=1
  if [ $x != 0 ]; then for f in $W/runs/ret/*/*.log; do echo "-- $f"; grep -v '_bucket' $f | tail -n 5 | cut -c1-200; done; fi
  rm -rf $W/runs/ret/*
done
exit $rc
