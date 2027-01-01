#!/bin/bash
# live.sh <run>...: each run is <bin dir name>:<option of live.py>, or
# qd4k:<rounds>:<bin dir names, comma>. Real processes on the runner, user space.
W=$HOME/.cache/gotmp/swblock; mkdir -p $W/tools $W/runs/ret $W/runs/agents/metrics/raw; cp swbci/*.py $W/tools/
nproc; free -m | sed -n 2p
rc=0
for run in "$@"; do
  IFS=: read -r b o names <<<"$run"
  if [ "$b" = qd4k ]; then
    for i in $(seq $o); do for n in ${names//,/ }; do timeout 400 python3 -u $W/tools/qd4k.py $PWD/$n 2>&1 | tail -n 3 | cut -c1-300; [ ${PIPESTATUS[0]} = 0 ] || rc=1; rm -rf $W/runs/ret/*; done; done
  else
    echo "== $b $o"; timeout 300 python3 -u $W/tools/live.py $PWD/$b $o 2>&1 | grep -v '_bucket' | cut -c1-400; [ ${PIPESTATUS[0]} = 0 ] || rc=1; rm -rf $W/runs/ret/*
  fi
done
exit $rc
