#!/bin/bash
# measure.sh <rounds> <arguments of reload.py>: the code before the change (bin-base) and the change (bin-head) take turns.
W=$HOME/.cache/gotmp/swblock; mkdir -p $W/tools $W/runs/ret; cp swbci/*.py $W/tools/
n=$1; shift; nproc; free -m | sed -n 2p
for i in $(seq $n); do for b in bin-base bin-head; do
  echo "== $b, round $i: $*"; timeout 300 python3 -u $W/tools/reload.py $PWD/$b "$@" 2>&1 | cut -c1-700; rm -rf $W/runs/ret/*
done; done
